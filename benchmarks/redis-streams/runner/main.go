package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxLatencySamples = 10000

type config struct {
	RedisAddr    string   `json:"redis_addr"`
	StreamName   string   `json:"stream_name"`
	Scenarios    []string `json:"scenarios"`
	Repeats      int      `json:"repeats"`
	Messages     int64    `json:"messages"`
	Producers    int      `json:"producers"`
	Consumers    int      `json:"consumers"`
	PayloadBytes int      `json:"payload_bytes"`
	BatchSize    int      `json:"batch_size"`
	ResultsDir   string   `json:"results_dir"`
}

type resultFile struct {
	RunID     string            `json:"run_id"`
	StartedAt string            `json:"started_at"`
	Config    config            `json:"config"`
	Redis     redisInfo         `json:"redis"`
	Results   []scenarioResult  `json:"results"`
	Summaries []scenarioSummary `json:"summaries,omitempty"`
}

type redisInfo struct {
	Version string `json:"version,omitempty"`
}

type scenarioResult struct {
	Name              string       `json:"name"`
	Iteration         int          `json:"iteration"`
	StreamKeys        []string     `json:"stream_keys"`
	Messages          int64        `json:"messages"`
	PayloadBytes      int          `json:"payload_bytes"`
	Workers           int          `json:"workers"`
	BatchSize         int          `json:"batch_size,omitempty"`
	ElapsedMillis     float64      `json:"elapsed_ms"`
	MessagesPerSec    float64      `json:"messages_per_sec"`
	ApproxBytesPerSec float64      `json:"approx_bytes_per_sec"`
	LatencyKind       string       `json:"latency_kind,omitempty"`
	Latency           latencyStats `json:"latency,omitempty"`
}

type scenarioSummary struct {
	Name                 string  `json:"name"`
	Runs                 int     `json:"runs"`
	MessagesPerSecMin    float64 `json:"messages_per_sec_min"`
	MessagesPerSecMedian float64 `json:"messages_per_sec_median"`
	MessagesPerSecMax    float64 `json:"messages_per_sec_max"`
	ElapsedMillisMedian  float64 `json:"elapsed_ms_median"`
}

type latencyStats struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	MaxMS   float64 `json:"max_ms"`
}

type latencyRecorder struct {
	stride int64
	mu     sync.Mutex
	values []time.Duration
}

func newLatencyRecorder(totalOps int64) *latencyRecorder {
	stride := int64(1)
	if totalOps > maxLatencySamples {
		stride = int64(math.Ceil(float64(totalOps) / float64(maxLatencySamples)))
	}
	return &latencyRecorder{stride: stride, values: make([]time.Duration, 0, minInt64(totalOps, maxLatencySamples))}
}

func (r *latencyRecorder) record(op int64, d time.Duration) {
	if op%r.stride != 0 {
		return
	}
	r.mu.Lock()
	r.values = append(r.values, d)
	r.mu.Unlock()
}

func (r *latencyRecorder) stats() latencyStats {
	r.mu.Lock()
	values := append([]time.Duration(nil), r.values...)
	r.mu.Unlock()
	if len(values) == 0 {
		return latencyStats{}
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return latencyStats{
		Samples: len(values),
		P50MS:   millis(percentile(values, 0.50)),
		P95MS:   millis(percentile(values, 0.95)),
		P99MS:   millis(percentile(values, 0.99)),
		MaxMS:   millis(values[len(values)-1]),
	}
}

type redisClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		fatal(err)
	}
	if err := os.MkdirAll(cfg.ResultsDir, 0o755); err != nil {
		fatal(err)
	}

	runID := time.Now().UTC().Format("20060102T150405Z")
	client, err := dialRedis(cfg.RedisAddr)
	if err != nil {
		fatal(err)
	}
	defer client.close()

	if _, err := client.do("PING"); err != nil {
		fatal(fmt.Errorf("redis ping failed: %w", err))
	}

	out := resultFile{
		RunID:     runID,
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Config:    cfg,
		Redis:     redisInfo{Version: redisVersion(client)},
	}

	for iteration := 1; iteration <= cfg.Repeats; iteration++ {
		for _, scenario := range cfg.Scenarios {
			switch strings.TrimSpace(scenario) {
			case "xadd":
				res, err := runXAdd(cfg, runID, iteration)
				if err != nil {
					fatal(err)
				}
				out.Results = append(out.Results, res)
				printSummary(res)
			case "xread":
				res, err := runXRead(cfg, runID, iteration)
				if err != nil {
					fatal(err)
				}
				out.Results = append(out.Results, res)
				printSummary(res)
			case "":
			default:
				fatal(fmt.Errorf("unknown scenario %q", scenario))
			}
		}
	}
	out.Summaries = summarizeResults(out.Results)

	if err := writeResults(cfg.ResultsDir, runID, out); err != nil {
		fatal(err)
	}
}

func loadConfig() (config, error) {
	cfg := config{
		RedisAddr:    envString("REDIS_ADDR", "127.0.0.1:6379"),
		StreamName:   envString("STREAM_NAME", "bench:stream"),
		Scenarios:    splitCSV(envString("SCENARIOS", "xadd,xread")),
		Repeats:      envInt("REPEATS", 1),
		Messages:     envInt64("MESSAGES", 100000),
		Producers:    envInt("PRODUCERS", 4),
		Consumers:    envInt("CONSUMERS", 4),
		PayloadBytes: envInt("PAYLOAD_BYTES", 128),
		BatchSize:    envInt("BATCH_SIZE", 100),
		ResultsDir:   envString("RESULTS_DIR", "results"),
	}
	if cfg.Messages <= 0 {
		return cfg, errors.New("MESSAGES must be greater than zero")
	}
	if cfg.Producers <= 0 {
		return cfg, errors.New("PRODUCERS must be greater than zero")
	}
	if cfg.Consumers <= 0 {
		return cfg, errors.New("CONSUMERS must be greater than zero")
	}
	if cfg.PayloadBytes <= 0 {
		return cfg, errors.New("PAYLOAD_BYTES must be greater than zero")
	}
	if cfg.BatchSize <= 0 {
		return cfg, errors.New("BATCH_SIZE must be greater than zero")
	}
	if len(cfg.Scenarios) == 0 {
		return cfg, errors.New("SCENARIOS must include at least one scenario")
	}
	if cfg.Repeats <= 0 {
		return cfg, errors.New("REPEATS must be greater than zero")
	}
	return cfg, nil
}

func runXAdd(cfg config, runID string, iteration int) (scenarioResult, error) {
	key := fmt.Sprintf("%s:xadd:%s:%d", cfg.StreamName, runID, iteration)
	client, err := dialRedis(cfg.RedisAddr)
	if err != nil {
		return scenarioResult{}, err
	}
	if _, err := client.do("DEL", key); err != nil {
		client.close()
		return scenarioResult{}, err
	}
	client.close()

	payload := strings.Repeat("x", cfg.PayloadBytes)
	recorder := newLatencyRecorder(cfg.Messages)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var next atomic.Int64
	var written atomic.Int64
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	var ready sync.WaitGroup
	clients := make([]*redisClient, 0, cfg.Producers)
	for i := 0; i < cfg.Producers; i++ {
		c, err := dialRedis(cfg.RedisAddr)
		if err != nil {
			closeClients(clients)
			return scenarioResult{}, err
		}
		clients = append(clients, c)
	}
	startCh := make(chan struct{})

	for _, client := range clients {
		c := client
		wg.Add(1)
		ready.Add(1)
		go func() {
			defer wg.Done()
			defer c.close()
			ready.Done()
			<-startCh
			for ctx.Err() == nil {
				op := next.Add(1)
				if op > cfg.Messages {
					return
				}
				opStart := time.Now()
				if _, err := c.do("XADD", key, "*", "payload", payload); err != nil {
					sendErr(errCh, err, cancel)
					return
				}
				recorder.record(op, time.Since(opStart))
				written.Add(1)
			}
		}()
	}
	ready.Wait()
	start := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(start)
	if err := firstErr(errCh); err != nil {
		return scenarioResult{}, err
	}

	verify, err := dialRedis(cfg.RedisAddr)
	if err != nil {
		return scenarioResult{}, err
	}
	defer verify.close()
	n, err := redisInt(verify.do("XLEN", key))
	if err != nil {
		return scenarioResult{}, err
	}
	if n != cfg.Messages {
		return scenarioResult{}, fmt.Errorf("xadd wrote %d messages but Redis reports %d", written.Load(), n)
	}

	return throughputResult("xadd", iteration, []string{key}, cfg.Messages, cfg.PayloadBytes, cfg.Producers, 0, elapsed, "command", recorder.stats()), nil
}

func runXRead(cfg config, runID string, iteration int) (scenarioResult, error) {
	keys := make([]string, cfg.Consumers)
	targets := distribute(cfg.Messages, cfg.Consumers)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s:xread:%s:%d:%d", cfg.StreamName, runID, iteration, i)
	}
	if err := preloadStreams(cfg, keys, targets); err != nil {
		return scenarioResult{}, err
	}

	recorder := newLatencyRecorder(countBatches(targets, cfg.BatchSize))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var read atomic.Int64
	var batches atomic.Int64
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	var ready sync.WaitGroup
	clients := make([]*redisClient, 0, cfg.Consumers)
	for i := 0; i < cfg.Consumers; i++ {
		c, err := dialRedis(cfg.RedisAddr)
		if err != nil {
			closeClients(clients)
			return scenarioResult{}, err
		}
		clients = append(clients, c)
	}
	startCh := make(chan struct{})

	for i := 0; i < cfg.Consumers; i++ {
		key := keys[i]
		target := targets[i]
		c := clients[i]
		wg.Add(1)
		ready.Add(1)
		go func() {
			defer wg.Done()
			defer c.close()
			ready.Done()
			<-startCh
			lastID := "0-0"
			var localRead int64
			for ctx.Err() == nil && localRead < target {
				opStart := time.Now()
				resp, err := c.do("XREAD", "COUNT", strconv.Itoa(cfg.BatchSize), "STREAMS", key, lastID)
				if err != nil {
					sendErr(errCh, err, cancel)
					return
				}
				ids, err := xreadIDs(resp)
				if err != nil {
					sendErr(errCh, err, cancel)
					return
				}
				if len(ids) == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				lastID = ids[len(ids)-1]
				localRead += int64(len(ids))
				read.Add(int64(len(ids)))
				batch := batches.Add(1)
				recorder.record(batch, time.Since(opStart))
			}
		}()
	}
	ready.Wait()
	start := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(start)
	if err := firstErr(errCh); err != nil {
		return scenarioResult{}, err
	}
	if read.Load() != cfg.Messages {
		return scenarioResult{}, fmt.Errorf("xread read %d messages, expected %d", read.Load(), cfg.Messages)
	}

	return throughputResult("xread", iteration, keys, cfg.Messages, cfg.PayloadBytes, cfg.Consumers, cfg.BatchSize, elapsed, "batch", recorder.stats()), nil
}

func preloadStreams(cfg config, keys []string, targets []int64) error {
	payload := strings.Repeat("x", cfg.PayloadBytes)
	errCh := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for i, key := range keys {
		target := targets[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := dialRedis(cfg.RedisAddr)
			if err != nil {
				sendErr(errCh, err, cancel)
				return
			}
			defer c.close()
			if _, err := c.do("DEL", key); err != nil {
				sendErr(errCh, err, cancel)
				return
			}
			for j := int64(0); ctx.Err() == nil && j < target; j++ {
				if _, err := c.do("XADD", key, "*", "payload", payload); err != nil {
					sendErr(errCh, err, cancel)
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr(errCh)
}

func throughputResult(name string, iteration int, keys []string, messages int64, payloadBytes int, workers int, batchSize int, elapsed time.Duration, latencyKind string, latency latencyStats) scenarioResult {
	seconds := elapsed.Seconds()
	return scenarioResult{
		Name:              name,
		Iteration:         iteration,
		StreamKeys:        keys,
		Messages:          messages,
		PayloadBytes:      payloadBytes,
		Workers:           workers,
		BatchSize:         batchSize,
		ElapsedMillis:     float64(elapsed.Microseconds()) / 1000,
		MessagesPerSec:    float64(messages) / seconds,
		ApproxBytesPerSec: float64(messages*int64(payloadBytes)) / seconds,
		LatencyKind:       latencyKind,
		Latency:           latency,
	}
}

func summarizeResults(results []scenarioResult) []scenarioSummary {
	byName := make(map[string][]scenarioResult)
	for _, result := range results {
		byName[result.Name] = append(byName[result.Name], result)
	}
	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)

	summaries := make([]scenarioSummary, 0, len(names))
	for _, name := range names {
		group := byName[name]
		msgRates := make([]float64, 0, len(group))
		elapsed := make([]float64, 0, len(group))
		for _, result := range group {
			msgRates = append(msgRates, result.MessagesPerSec)
			elapsed = append(elapsed, result.ElapsedMillis)
		}
		sort.Float64s(msgRates)
		sort.Float64s(elapsed)
		summaries = append(summaries, scenarioSummary{
			Name:                 name,
			Runs:                 len(group),
			MessagesPerSecMin:    msgRates[0],
			MessagesPerSecMedian: medianFloat64(msgRates),
			MessagesPerSecMax:    msgRates[len(msgRates)-1],
			ElapsedMillisMedian:  medianFloat64(elapsed),
		})
	}
	return summaries
}

func writeResults(dir, runID string, out resultFile) error {
	pretty, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	jsonPath := filepath.Join(dir, runID+".json")
	if err := os.WriteFile(jsonPath, append(pretty, '\n'), 0o644); err != nil {
		return err
	}

	var text bytes.Buffer
	fmt.Fprintf(&text, "redis streams benchmark %s\n\n", runID)
	for _, res := range out.Results {
		fmt.Fprintf(&text, "%s[%d]: %d messages in %.2f ms = %.0f msg/s\n", res.Name, res.Iteration, res.Messages, res.ElapsedMillis, res.MessagesPerSec)
	}
	if len(out.Summaries) > 0 {
		fmt.Fprintf(&text, "\nsummary\n")
		for _, summary := range out.Summaries {
			fmt.Fprintf(&text, "%s: %d runs, median %.0f msg/s, min %.0f, max %.0f\n", summary.Name, summary.Runs, summary.MessagesPerSecMedian, summary.MessagesPerSecMin, summary.MessagesPerSecMax)
		}
	}
	textPath := filepath.Join(dir, runID+".txt")
	if err := os.WriteFile(textPath, text.Bytes(), 0o644); err != nil {
		return err
	}
	fmt.Printf("\nwrote %s\nwrote %s\n", jsonPath, textPath)
	return nil
}

func printSummary(res scenarioResult) {
	fmt.Printf("%s[%d]: %d messages, %.2f ms, %.0f msg/s, %.2f MB/s, %s latency p95 %.3f ms\n",
		res.Name,
		res.Iteration,
		res.Messages,
		res.ElapsedMillis,
		res.MessagesPerSec,
		res.ApproxBytesPerSec/(1024*1024),
		res.LatencyKind,
		res.Latency.P95MS,
	)
}

func closeClients(clients []*redisClient) {
	for _, client := range clients {
		client.close()
	}
}

func dialRedis(addr string) (*redisClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return &redisClient{conn: conn, r: bufio.NewReader(conn), w: bufio.NewWriter(conn)}, nil
}

func (c *redisClient) close() {
	_ = c.conn.Close()
}

func (c *redisClient) do(args ...string) (any, error) {
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	if err := writeCommand(c.w, args...); err != nil {
		return nil, err
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	return readResp(c.r)
}

func writeCommand(w *bufio.Writer, args ...string) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, arg := range args {
		if _, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(arg), arg); err != nil {
			return err
		}
	}
	return nil
}

func readResp(r *bufio.Reader) (any, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	switch prefix {
	case '+':
		return readLine(r)
	case '-':
		line, _ := readLine(r)
		return nil, errors.New(line)
	case ':':
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		return strconv.ParseInt(line, 10, 64)
	case '$':
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return nil, nil
		}
		values := make([]any, n)
		for i := 0; i < n; i++ {
			values[i], err = readResp(r)
			if err != nil {
				return nil, err
			}
		}
		return values, nil
	default:
		return nil, fmt.Errorf("unexpected RESP prefix %q", prefix)
	}
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func xreadIDs(resp any) ([]string, error) {
	if resp == nil {
		return nil, nil
	}
	streams, ok := resp.([]any)
	if !ok {
		return nil, fmt.Errorf("unexpected XREAD response type %T", resp)
	}
	var ids []string
	for _, streamResp := range streams {
		streamParts, ok := streamResp.([]any)
		if !ok || len(streamParts) != 2 {
			return nil, fmt.Errorf("unexpected XREAD stream entry %v", streamResp)
		}
		entries, ok := streamParts[1].([]any)
		if !ok {
			return nil, fmt.Errorf("unexpected XREAD entries %v", streamParts[1])
		}
		for _, entry := range entries {
			entryParts, ok := entry.([]any)
			if !ok || len(entryParts) < 1 {
				return nil, fmt.Errorf("unexpected XREAD message entry %v", entry)
			}
			id, ok := entryParts[0].(string)
			if !ok {
				return nil, fmt.Errorf("unexpected XREAD message id %v", entryParts[0])
			}
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func redisVersion(c *redisClient) string {
	resp, err := c.do("INFO", "server")
	if err != nil {
		return ""
	}
	info, ok := resp.(string)
	if !ok {
		return ""
	}
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "redis_version:") {
			return strings.TrimPrefix(line, "redis_version:")
		}
	}
	return ""
}

func redisInt(resp any, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	n, ok := resp.(int64)
	if !ok {
		return 0, fmt.Errorf("expected integer Redis reply, got %T", resp)
	}
	return n, nil
}

func sendErr(ch chan<- error, err error, cancel context.CancelFunc) {
	select {
	case ch <- err:
		cancel()
	default:
	}
}

func firstErr(ch <-chan error) error {
	select {
	case err := <-ch:
		return err
	default:
		return nil
	}
}

func distribute(total int64, buckets int) []int64 {
	out := make([]int64, buckets)
	base := total / int64(buckets)
	rem := total % int64(buckets)
	for i := range out {
		out[i] = base
		if int64(i) < rem {
			out[i]++
		}
	}
	return out
}

func countBatches(targets []int64, batchSize int) int64 {
	var out int64
	for _, target := range targets {
		out += int64(math.Ceil(float64(target) / float64(batchSize)))
	}
	return out
}

func percentile(values []time.Duration, p float64) time.Duration {
	if len(values) == 1 {
		return values[0]
	}
	idx := int(math.Ceil(float64(len(values))*p)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return values[idx]
}

func medianFloat64(values []float64) float64 {
	if len(values) == 1 {
		return values[0]
	}
	mid := len(values) / 2
	if len(values)%2 == 1 {
		return values[mid]
	}
	return (values[mid-1] + values[mid]) / 2
}

func millis(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

func minInt64(a int64, b int) int {
	if a < int64(b) {
		return int(a)
	}
	return b
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func envString(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func envInt(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		fatal(fmt.Errorf("%s must be an integer: %w", key, err))
	}
	return parsed
}

func envInt64(key string, fallback int64) int64 {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		fatal(fmt.Errorf("%s must be an integer: %w", key, err))
	}
	return parsed
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}

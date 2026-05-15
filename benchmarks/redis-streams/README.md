# Redis Streams benchmarks

Small Dockerized throughput benchmarks for Redis Streams. The suite starts a
pinned Redis container, runs a benchmark runner container, and writes structured
output to `benchmarks/redis-streams/results/`.

## Run

From the repository root:

```sh
make bench-redis-streams
```

Clean up Redis containers and volumes:

```sh
make bench-redis-streams-clean
```

## Configure

Override settings with environment variables passed to Docker Compose:

```sh
REPEATS=5 MESSAGES=10000 PRODUCERS=2 CONSUMERS=2 make bench-redis-streams
```

Supported settings:

| Variable | Default | Meaning |
| --- | ---: | --- |
| `SCENARIOS` | `xadd,xread` | Comma-separated scenarios to run. |
| `REPEATS` | `1` | Number of measured runs per scenario. |
| `MESSAGES` | `100000` | Total messages per scenario. |
| `PRODUCERS` | `4` | Concurrent `XADD` workers. |
| `CONSUMERS` | `4` | Concurrent `XREAD` workers. |
| `PAYLOAD_BYTES` | `128` | Bytes in the `payload` field. |
| `BATCH_SIZE` | `100` | `XREAD COUNT` value. |

## Scenarios

- `xadd`: writes `MESSAGES` entries to a fresh stream with `PRODUCERS`
  concurrent connections. Latency is measured per `XADD` command.
- `xread`: preloads one stream per consumer, then reads `MESSAGES` entries with
  `CONSUMERS` concurrent connections and `XREAD COUNT BATCH_SIZE`. Latency is
  measured per `XREAD` batch, not per message.

## Output

Each run writes a JSON result and a short text summary:

```text
benchmarks/redis-streams/results/<run-id>.json
benchmarks/redis-streams/results/<run-id>.txt
```

The JSON includes run configuration, Redis version, elapsed time, messages/sec,
approximate payload bytes/sec, latency kind, sampled latency percentiles, and
per-scenario summary statistics. Byte throughput is payload-only and does not
include Redis metadata or RESP framing. Compare results on the same host and
Docker configuration; absolute numbers vary by machine.

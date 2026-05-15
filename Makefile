.PHONY: bench-redis-streams bench-redis-streams-clean

bench-redis-streams:
	docker compose -f benchmarks/redis-streams/docker-compose.yml run --rm bench

bench-redis-streams-clean:
	docker compose -f benchmarks/redis-streams/docker-compose.yml down -v --remove-orphans

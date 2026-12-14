## Compile
```bash
cargo build --release
```

## Start PostgreSQL
```bash
docker compose up -d postgres
until docker compose exec -T postgres pg_isready -q -h 127.0.0.1 -U lab2 -d lab2; do sleep 1; done
```

## Run PostgreSQL benchmark
Create the benchmark database once.
```bash
docker compose exec -T postgres createdb -U lab2 lab2_benchmark
docker compose exec -T postgres psql -U lab2 -d lab2_benchmark -f /docker-entrypoint-initdb.d/01-user-counter.sql
export BENCH_DATABASE_URL='postgres://lab2:lab2@127.0.0.1:5432/lab2_benchmark'
./target/release/pg_bench
```

### Run individual scenarios
```bash
./target/release/pg_bench lost-update
./target/release/pg_bench serializable-no-retry
./target/release/pg_bench serializable
./target/release/pg_bench in-place
./target/release/pg_bench row-lock
./target/release/pg_bench optimistic
```
Use `--jitter-ms 0` to disable the default 1–5 ms delay.

## Run InMemory counter
```bash
./target/release/server memory
```

## Run File counter
```bash
COUNTER_FILE="$(mktemp)" ./target/release/server file
```

## Run PostgreSQL counter
```bash
docker compose exec -T postgres psql -U lab2 -d lab2 -c 'UPDATE user_counter SET counter = 0, version = 0 WHERE user_id = 1'
DATABASE_URL='postgres://lab2:lab2@127.0.0.1:5432/lab2' ./target/release/server postgres
```

## Get counter
```bash
curl http://127.0.0.1:3000/count
```

## Increment counter
```bash
curl -X POST http://127.0.0.1:3000/inc
```

## Run tests with `hey`
Start with a fresh counter for each test.
```bash
curl -fsS -w '\n' http://127.0.0.1:3000/count
hey -m POST -n 100000 -c 10 http://127.0.0.1:3000/inc
curl -fsS -w '\n' http://127.0.0.1:3000/count
```

## Test PostgreSQL recovery
After the PostgreSQL benchmark, run:
```bash
docker compose exec -T postgres psql -U lab2 -d lab2 -Atc 'SELECT counter FROM user_counter WHERE user_id = 1'
docker compose kill -s SIGKILL postgres
docker compose start postgres
until docker compose exec -T postgres pg_isready -q -h 127.0.0.1 -U lab2 -d lab2; do sleep 1; done
docker compose exec -T postgres psql -U lab2 -d lab2 -Atc 'SELECT counter FROM user_counter WHERE user_id = 1'
```

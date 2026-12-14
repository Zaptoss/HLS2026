## Compile
```bash
cargo build --release
```

## Start Hazelcast cluster
```bash
docker compose up -d hazelcast-1 hazelcast-2 hazelcast-3
docker compose logs hazelcast-1 hazelcast-2 hazelcast-3
```
Wait for the CP Subsystem to initialize with three members.

## Run Hazelcast benchmark
```bash
./target/release/hz_bench
```

### Run individual scenarios
```bash
./target/release/hz_bench unlocked
./target/release/hz_bench pessimistic
./target/release/hz_bench optimistic
./target/release/hz_bench atomic-long
```

## Get CP Subsystem logs
```bash
docker compose logs --no-color hazelcast-1 hazelcast-2 hazelcast-3 > hazelcast-cp.log
```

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
docker compose up -d postgres
until docker compose exec -T postgres pg_isready -q -h 127.0.0.1 -U lab3 -d lab3; do sleep 1; done
docker compose exec -T postgres psql -U lab3 -d lab3 -c 'UPDATE user_counter SET counter = 0, version = 0 WHERE user_id = 1'
DATABASE_URL='postgres://lab3:lab3@127.0.0.1:5432/lab3' ./target/release/server postgres
```

## Run Hazelcast counter
```bash
HAZELCAST_COUNTER_NAME="web-bench-$(date +%s%N)" ./target/release/server hazelcast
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

## Test Hazelcast node failure
```bash
curl -fsS -w '\n' http://127.0.0.1:3000/count
docker compose kill -s SIGKILL hazelcast-1
curl -fsS --retry 5 --retry-all-errors -w '\n' http://127.0.0.1:3000/count
```

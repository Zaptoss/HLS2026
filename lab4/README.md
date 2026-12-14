## Compile
```bash
cargo build --release
```

## Start MongoDB replica set
```bash
docker compose up -d mongo-init
docker compose wait mongo-init
docker compose logs --no-color mongo-init
```

## Run MongoDB benchmark
```bash
./target/release/mongo_bench
```

### Run individual scenarios
```bash
./target/release/mongo_bench w1
./target/release/mongo_bench majority
./target/release/mongo_bench w1-failover
./target/release/mongo_bench majority-failover
```
The failover scenarios stop and restore the current Primary automatically.

## Run MongoDB counter
```bash
MONGODB_COUNTER_ID="web-bench-$(date +%s%N)" ./target/release/server mongodb
```
The Web-counter uses `writeConcern: majority`.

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

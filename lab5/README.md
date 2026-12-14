## Compile
```bash
cargo build --release
```

## Start Cassandra cluster
```bash
docker compose up -d --wait
docker compose exec -T cassandra-1 nodetool status
```

## Create shop schema and run queries
```bash
docker compose exec -T cassandra-1 cqlsh 127.0.0.1 -f /lab/shop.cql
docker compose exec -T cassandra-1 cqlsh 127.0.0.1 -f /lab/shop-queries.cql
```

## Run replication tests
```bash
bash cassandra/replication-demo.sh
```

## Initialize counter schema
```bash
docker compose exec -T cassandra-1 cqlsh 127.0.0.1 -f /lab/replication.cql
```

## Run Cassandra benchmark
```bash
./target/release/cassandra_bench
```

## Run Cassandra counter with ONE
```bash
CASSANDRA_COUNTER_ID="web-one-$(date +%s%N)" ./target/release/server --consistency one
```

## Run Cassandra counter with QUORUM
```bash
CASSANDRA_COUNTER_ID="web-quorum-$(date +%s%N)" ./target/release/server --consistency quorum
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
Run each consistency mode separately with a fresh counter.
```bash
curl -fsS -w '\n' http://127.0.0.1:3000/count
hey -m POST -n 100000 -c 10 http://127.0.0.1:3000/inc
curl -fsS -w '\n' http://127.0.0.1:3000/count
```

## Compile
```bash
cargo build --release --locked
```

## Run PostgreSQL counter
```bash
docker compose up -d --wait postgres

COUNTER_BACKEND=postgres \
DATABASE_URL=postgres://adv_lab1:adv_lab1@127.0.0.1:5832/adv_lab1 \
cargo run --release --locked
```

## Build Hazelcast image
```bash
docker compose build hazelcast-1
```

## Run Hazelcast Write-through cluster
```bash
docker compose stop hazelcast-1 hazelcast-2 hazelcast-3

WRITE_DELAY_SECONDS=0 docker compose up -d --wait \
  hazelcast-1 hazelcast-2 hazelcast-3
```

## Run Hazelcast Write-behind cluster
```bash
docker compose stop hazelcast-1 hazelcast-2 hazelcast-3

WRITE_DELAY_SECONDS=5 docker compose up -d --wait \
  hazelcast-1 hazelcast-2 hazelcast-3
```

## Run Hazelcast counter
```bash
COUNTER_BACKEND=hazelcast \
HAZELCAST_CLUSTER=adv-lab1 \
HAZELCAST_MEMBERS=127.0.0.1:5801,127.0.0.1:5802,127.0.0.1:5803 \
cargo run --release --locked
```

## Get counter
```bash
curl http://127.0.0.1:3000/count?user_id=42
```

## Increment counter
```bash
curl -X POST http://127.0.0.1:3000/inc \
  -H 'Content-Type: application/json' \
  -d '{"user_id":42}'
```

## Run tests with `hey`

Use a new `user_id` for each benchmark.

```bash
base_url=http://127.0.0.1:3000
user_id=42001

curl -fsS "$base_url/count?user_id=$user_id"

hey -n 100000 -c 10 -m POST -T application/json \
  -d "{\"user_id\":$user_id}" "$base_url/inc"

curl -fsS "$base_url/count?user_id=$user_id"
```

## Verify PostgreSQL counter
```bash
docker compose exec -T postgres psql -U adv_lab1 -d adv_lab1 \
  -c 'SELECT * FROM user_counter;'
```

For Write-behind, wait until the counter is synchronized with PostgreSQL.

## Verify Read-through

Run with the Hazelcast backend and use an uncached `user_id`.

```bash
docker compose exec -T postgres psql -U adv_lab1 -d adv_lab1 \
  -c 'INSERT INTO user_counter (user_id, counter) VALUES (42999, 37);'

curl http://127.0.0.1:3000/count?user_id=42999
```

Expected result: `37`.

## Stop cluster
```bash
docker compose stop
```

## Remove cluster and test data
```bash
docker compose down -v
```
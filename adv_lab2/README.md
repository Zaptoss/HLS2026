# Advanced Lab 2 — Transactional Outbox

A fault-tolerant transfer service in Rust that moves 1,000,000 units between PostgreSQL and PostgreSQL or MongoDB using the Transactional Outbox pattern.

[Algorithm design and invariants](DESIGN.md).

## Compile

```bash
cargo build --release --locked
```

## Build Docker image

```bash
docker compose build coordinator
```

## Start databases

```bash
docker compose up -d --wait source target-pp target-pm
```

## Initialize MongoDB replica set

```bash
docker compose run --rm mongo-init
```

## Create coordinator container

```bash
docker compose create coordinator
```

## Run full benchmark matrix

```bash
docker compose run --rm benchmark \
  --units 1000000 \
  --output /results/final/runs.jsonl \
  matrix
```

## Run PostgreSQL → PostgreSQL experiments

```bash
docker compose run --rm benchmark single pp baseline 4
docker compose run --rm benchmark single pp kill-service 4
docker compose run --rm benchmark single pp kill-source 4
docker compose run --rm benchmark single pp kill-target 4
```

## Run PostgreSQL → MongoDB experiments

```bash
docker compose run --rm benchmark single pm baseline 16
docker compose run --rm benchmark single pm kill-service 16
docker compose run --rm benchmark single pm kill-source 16
docker compose run --rm benchmark single pm kill-target 16
```

## Run a small test

```bash
docker compose run --rm benchmark --units 1000 single pp baseline 4
```

## Verify transfer results

```bash
docker compose run --rm benchmark reconcile
```

Expected result for 1,000,000 units:

```json
{
  "a": 0,
  "b": 1000000,
  "sum": 1000000,
  "outbox_pending": 0,
  "receipt_units": 1000000
}
```

## Generate benchmark report

```bash
pip install matplotlib
python3 report.py results/final/runs.jsonl
```

## Stop containers

```bash
docker compose stop
```

## Remove containers and test data

```bash
docker compose down -v
```

Database data is stored on tmpfs volumes and is lost when the volumes are unmounted. Benchmark results are preserved in the `results` directory.

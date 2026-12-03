## Compile
```bash
cargo build --release
```

## Run InMemory counter
```bash
cargo run --bin server -- memory
```

## Run File counter
```bash
cargo run --bin server -- file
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
```bash
hey -m POST -n 10000 -c 1 http://127.0.0.1:3000/inc
hey -m POST -n 20000 -c 2 http://127.0.0.1:3000/inc
hey -m POST -n 50000 -c 5 http://127.0.0.1:3000/inc
hey -m POST -n 100000 -c 10 http://127.0.0.1:3000/inc
```

# Flame Graph
### Install flamegraph
```bash
cargo install flamegraph --locked
```
### Run server in required mode
```bash
mode=memory
CARGO_PROFILE_RELEASE_DEBUG=2 cargo flamegraph --root --bin server -o "profiles/$mode.svg" -c "record -e cpu-clock -F 499 --call-graph dwarf" -- "$mode"
```
In `profiles` you can find flamegraphs after server stopping

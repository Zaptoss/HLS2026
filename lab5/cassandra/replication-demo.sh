#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

network=lab5-cluster
nodes=(cassandra-1 cassandra-2 cassandra-3)
down_node=
isolated=()

run() {
    printf '$'
    printf ' %q' "$@"
    printf '\n'
    "$@"
}

status() {
    local node=$1
    shift
    docker compose exec -T "$node" nodetool status "$@"
}

wait_for_nodes() {
    local node=$1 up=$2 down=$3 output
    local deadline=$((SECONDS + 120))
    until (( SECONDS >= deadline )); do
        if output=$(status "$node" 2>/dev/null) &&
            awk -v up="$up" -v down="$down" '
                $1 == "UN" { live++ }
                $1 == "DN" { dead++ }
                END { exit !(live == up && dead == down) }' <<< "$output"; then
            return
        fi
        sleep 2
    done
    printf 'Timed out waiting for %s to see %s UN and %s DN\n' "$node" "$up" "$down" >&2
    return 1
}

cql() {
    run docker compose exec -T "$1" cqlsh 127.0.0.1 -e "$2"
}

endpoints() {
    docker compose exec -T cassandra-1 nodetool getendpoints "$1" samples "$2"
}

restore_network() {
    local node container failed=()
    for node in "${isolated[@]}"; do
        if ! container=$(docker compose ps -q "$node") ||
            ! run docker network connect --ip "172.30.50.1${node#cassandra-}" --alias "$node" "$network" "$container"; then
            failed+=("$node")
        fi
    done
    isolated=("${failed[@]}")
    (( ${#isolated[@]} == 0 ))
}

cleanup() {
    local result=$?
    trap - EXIT
    if ! restore_network; then
        result=1
    fi
    if [[ -n $down_node ]] && ! run docker compose start "$down_node"; then
        result=1
    fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf '\n=== Cluster and replicas ===\n'
wait_for_nodes cassandra-1 3 0
run docker compose exec -T cassandra-1 nodetool status
run docker compose exec -T cassandra-1 cqlsh 127.0.0.1 -f /lab/replication.cql

for rf in 1 2 3; do
    keyspace=lab5_rf$rf
    node=${nodes[rf - 1]}
    cql "$node" "CONSISTENCY ALL; INSERT INTO $keyspace.samples (id, value) VALUES (1, 'written via $node'); INSERT INTO $keyspace.samples (id, value) VALUES (2, 'second row');"
    cql "${nodes[rf % 3]}" "CONSISTENCY ALL; SELECT * FROM $keyspace.samples WHERE id IN (1, 2);"
    run docker compose exec -T cassandra-1 nodetool status "$keyspace"
    run docker compose exec -T cassandra-1 nodetool getendpoints "$keyspace" samples 1
done

printf '\n=== One node stopped ===\n'
down_ip=172.30.50.13
affected_key=
healthy_key=
for key in {1..48}; do
    if [[ -z $affected_key ]]; then
        replicas=$(endpoints lab5_rf1 "$key")
        if [[ $replicas == *"$down_ip"* ]]; then
            affected_key=$key
        fi
    fi
    if [[ -z $healthy_key ]]; then
        replicas=$(endpoints lab5_rf2 "$key")
        if [[ $replicas != *"$down_ip"* ]]; then
            healthy_key=$key
        fi
    fi
    if [[ -n $affected_key && -n $healthy_key ]]; then
        break
    fi
done
if [[ -z $affected_key || -z $healthy_key ]]; then
    echo "Could not find test keys with the required replica placement" >&2
    exit 1
fi
printf 'Affected key: %s. Key replicated on live nodes: %s.\n' "$affected_key" "$healthy_key"

for rf in 1 2 3; do
    keyspace=lab5_rf$rf
    cql cassandra-1 "CONSISTENCY ALL; INSERT INTO $keyspace.samples (id, value) VALUES ($affected_key, 'before shutdown');"
    run docker compose exec -T cassandra-1 nodetool getendpoints "$keyspace" samples "$affected_key"
    if (( rf < 3 )); then
        cql cassandra-1 "CONSISTENCY ALL; INSERT INTO $keyspace.samples (id, value) VALUES ($healthy_key, 'before shutdown');"
        run docker compose exec -T cassandra-1 nodetool getendpoints "$keyspace" samples "$healthy_key"
    fi
done

down_node=cassandra-3
run docker compose stop "$down_node"
wait_for_nodes cassandra-1 2 1
run docker compose exec -T cassandra-1 nodetool status

probe() {
    local level=$1 statement=$2 expected=$3 output observed
    if output=$(cql cassandra-1 "CONSISTENCY $level; $statement" 2>&1); then
        observed=OK
    elif [[ $output == *"Unavailable"* ]]; then
        observed=UNAVAILABLE
    else
        observed=ERROR
    fi
    printf '%s\nResult: %s (expected %s)\n' "$output" "$observed" "$expected"
    [[ $observed == "$expected" ]]
}

levels=(ONE TWO THREE)
for rf in 1 2 3; do
    keyspace=lab5_rf$rf
    for ((required = 1; required <= rf; required++)); do
        level=${levels[required - 1]}
        expected=OK
        if (( required == rf )); then
            expected=UNAVAILABLE
        fi
        probe "$level" "UPDATE $keyspace.samples SET value = 'write at $level' WHERE id = $affected_key;" "$expected"
        probe "$level" "SELECT * FROM $keyspace.samples WHERE id = $affected_key;" "$expected"
        if (( rf < 3 )); then
            probe "$level" "UPDATE $keyspace.samples SET value = 'write at $level' WHERE id = $healthy_key;" OK
            probe "$level" "SELECT * FROM $keyspace.samples WHERE id = $healthy_key;" OK
        fi
    done
done

run docker compose start "$down_node"
wait_for_nodes cassandra-1 3 0
down_node=

printf '\n=== Three isolated nodes and a conflicting write ===\n'
for node in "${nodes[@]}"; do
    container=$(docker compose ps -q "$node")
    run docker network disconnect "$network" "$container"
    isolated+=("$node")
done
for node in "${nodes[@]}"; do
    wait_for_nodes "$node" 1 2
    run docker compose exec -T "$node" nodetool status
done

# The second write has the largest cell timestamp; the third arrives later.
now=$(date +%s%6N)
conflict_id=$(( -$(date +%s) ))
timestamps=("$now" "$((now + 2))" "$((now + 1))")
for index in "${!nodes[@]}"; do
    node=${nodes[index]}
    value=from-$node
    timestamp=${timestamps[index]}
    cql "$node" "CONSISTENCY ONE; UPDATE lab5_rf3.samples USING TIMESTAMP $timestamp SET value = '$value' WHERE id = $conflict_id;"
    local_read=$(cql "$node" "CONSISTENCY ONE; SELECT value, WRITETIME(value) FROM lab5_rf3.samples WHERE id = $conflict_id;")
    printf '%s\n' "$local_read"
    [[ $local_read == *"$value"* && $local_read == *"$timestamp"* ]]
done

restore_network
for node in "${nodes[@]}"; do
    wait_for_nodes "$node" 3 0
done
run docker compose exec -T cassandra-1 nodetool status
for node in "${nodes[@]}"; do
    merged=$(cql "$node" "CONSISTENCY ALL; SELECT value, WRITETIME(value) FROM lab5_rf3.samples WHERE id = $conflict_id;")
    printf '%s\n' "$merged"
    [[ $merged == *"from-${nodes[1]}"* && $merged == *"${timestamps[1]}"* ]]
done

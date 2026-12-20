#!/usr/bin/env bash
# Shared by the five management commands. Do not source the secrets file.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
project=${COMPOSE_PROJECT_NAME:-nt132-kafka}
env_file=${STACK_ENV:-.env}
[[ "$project" =~ ^nt132-kafka(-test-[a-z0-9-]+)?$ ]] || { echo "Unexpected project: $project" >&2; exit 1; }
[[ -f "$env_file" ]] || { echo "Missing $env_file. Copy .env.example and set passwords." >&2; exit 1; }
export MSYS_NO_PATHCONV=1
unset COMPOSE_PROFILES
command -v timeout >/dev/null || { echo "Install coreutils (timeout)" >&2; exit 1; }
timeout 20 docker info >/dev/null
timeout 20 docker compose version
dc() {
    timeout --kill-after=10s "${LIMIT:-45}" docker compose -p "$project" --env-file "$env_file" \
        -f docker-compose.yml -f docker-compose.local.yml \
        -f docker-compose.cdc.yml -f docker-compose.cdc.local.yml --profile inventory "$@"
}
echo "Project $project | $env_file"
dc config -q
apps=(inventory payment notification stock-view)
check() {
    dc exec -T "$1" python -B - "$2" < scripts/check_stack.py
}
wait_stack() {
    local until_time=$((SECONDS+180))
    until check inventory ready; do
        if (( SECONDS >= until_time )); then
            echo "Readiness timeout. Check bash scripts/status.sh" >&2
            return 1
        fi
        sleep 3
    done
}
verify_stack() {
    check inventory ready || return 1
    local inv view
    inv=$(check inventory inventory) || return 1
    view=$(check stock-view stock_view) || return 1
    check payment payment || return 1
    check notification notification || return 1
    if [[ -z "$inv" || "$inv" != "$view" ]]; then
        echo "P01-P10 mismatch: Inventory=$inv Stock View=$view" >&2
        return 1
    fi
    echo "Inventory = Stock View (id, stock, version): $inv"
}
start_stack() {
    LIMIT=720 dc up -d --no-build "${apps[@]}"
    wait_stack
}
setup_stack() {
    LIMIT=1200 dc build inventory
    start_stack
    dc exec -T inventory python -m scripts.seed_demo_products
    local until_time=$((SECONDS+120))
    until verify_stack; do
        if (( SECONDS >= until_time )); then
            echo "Verification timeout" >&2
            return 1
        fi
        sleep 3
    done
    echo "Setup complete: $project"
}
stop_stack() {
    LIMIT=240 dc stop --timeout 30
}
status_stack() {
    dc ps -a
    dc exec -T connect curl -fsS --max-time 10 http://connect:8083/connectors/nt132-inventory/status |
        sed -E 's/"trace"[[:space:]]*:[[:space:]]*".*/"trace":"omitted"/' || echo "Connect unavailable"
    echo
    dc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups --state
    dc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups
}

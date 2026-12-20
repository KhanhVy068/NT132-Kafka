#!/usr/bin/env bash
# Shared by the five management commands. Do not source the secrets file.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
project=${COMPOSE_PROJECT_NAME:-nt132-kafka}
if [[ -f .env.vm && -z ${STACK_MODE:-} ]]; then
    echo "Run source scripts/select.sh distributed or explicitly choose local" >&2
    exit 1
fi
extra=()
case "${STACK_MODE:-local}" in
    local) env_file=${STACK_ENV:-.env}; [[ "$env_file" != .env.vm ]] || exit 1 ;;
    distributed)
        env_file=${STACK_ENV:-.env.vm}
        [[ "$env_file" != .env.test4b ]] || exit 1
        extra=(-f docker-compose.distributed.yml) ;;
    *) echo "Unknown STACK_MODE" >&2; exit 1 ;;
esac
[[ "$project" =~ ^nt132-kafka(-[a-z0-9-]+)?$ ]] || { echo "Unexpected project: $project" >&2; exit 1; }
[[ "$env_file" =~ ^\.env(\.[a-zA-Z0-9_-]+)?$ && "$env_file" != *.example ]] || exit 1
[[ -f "$env_file" ]] || { echo "Missing $env_file. Copy .env.example and set passwords." >&2; exit 1; }
export MSYS_NO_PATHCONV=1
unset COMPOSE_PROFILES
command -v timeout >/dev/null || { echo "Install coreutils (timeout)" >&2; exit 1; }
timeout 20 docker info >/dev/null
timeout 20 docker compose version
dc() {
    timeout --kill-after=10s "${LIMIT:-45}" docker compose -p "$project" --env-file "$env_file" \
        -f docker-compose.yml -f docker-compose.local.yml \
        -f docker-compose.cdc.yml -f docker-compose.cdc.local.yml "${extra[@]}" --profile inventory "$@"
}
echo "Project $project | $env_file"
dc config -q
if (( ${#extra[@]} )); then
    services=$(dc config --services)
    if grep -Eq '^(broker|topic-init)$' <<< "$services"; then
        echo "Broker must be absent on VM Application" >&2
        exit 1
    fi
fi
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
    if (( ${#extra[@]} )); then
        local deadline=$((SECONDS+90))
        until dc run --rm --no-deps -T --entrypoint python uc02 -B - broker < scripts/check_stack.py; do
            if (( SECONDS >= deadline )); then echo "Check Kafka VM, advertised host and topics" >&2; return 1; fi
            sleep 3
        done
    fi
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
    if (( ${#extra[@]} )); then
        dc run --rm --no-deps -T --entrypoint python uc02 -B - broker < scripts/check_stack.py
        dc run --rm --no-deps -T --entrypoint python uc02 -B -c 'from demo.observer import AdminClient, BOOTSTRAP_SERVERS, sample; print(sample(AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})))'
        return
    fi
    dc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups --state
    dc exec -T broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --all-groups
}

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export MSYS_NO_PATHCONV=1
unset COMPOSE_PROFILES
dc() { docker compose --env-file .env -f docker-compose.yml "$@"; }
topics() {
    dc exec -T -e BOOTSTRAP_SERVER=kafka:19092 -e KAFKA_BIN=/opt/kafka/bin \
        -e CDC_TOPIC_PREFIX=nt132_inventory -e VERIFY_ONLY="$1" kafka bash /work/topics/init_topics.sh
}
dc config -q
case "${1:-}" in
    setup) dc up -d --wait --wait-timeout 180 kafka; topics 0 ;;
    start) dc up -d --wait --wait-timeout 180 kafka ;;
    topics) topics 0 ;;
    verify) topics 1 ;;
    status) dc ps -a
        dc exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --all-groups ;;
    stop) dc stop --timeout 30 kafka ;;
    *) echo "bash scripts/stack.sh {setup|start|topics|verify|status|stop}" >&2; exit 2 ;;
esac

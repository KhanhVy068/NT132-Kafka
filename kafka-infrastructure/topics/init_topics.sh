#!/usr/bin/env bash
set -euo pipefail

verify_description() {
    local description="$1" expected_partitions="$2" expected_rf="$3"
    local line actual_partitions actual_rf
    while IFS= read -r line; do
        if [[ "$line" =~ PartitionCount:[[:space:]]*([0-9]+)([[:space:]]|$) ]]; then
            actual_partitions="${BASH_REMATCH[1]}"
            if [[ ! "$line" =~ ReplicationFactor:[[:space:]]*([0-9]+)([[:space:]]|$) ]]; then
                return 1
            fi
            actual_rf="${BASH_REMATCH[1]}"
            [[ "$actual_partitions" == "$expected_partitions" &&
               "$actual_rf" == "$expected_rf" ]]
            return
        fi
    done <<< "$description"
    return 1
}

main() {
    local bootstrap="${BOOTSTRAP_SERVER:-localhost:9092}"
    local cli="${KAFKA_BIN:+$KAFKA_BIN/}kafka-topics.sh"
    local topic description
    local partitions=2 rf=1
    local topics=(orders.created inventory.results payments.results inventory.updated)
    for topic in "${topics[@]}"; do
        if [[ ${VERIFY_ONLY:-0} != 1 ]]; then
            "$cli" --bootstrap-server "$bootstrap" --create --if-not-exists \
                --topic "$topic" --partitions "$partitions" --replication-factor "$rf"
        fi
        description=$("$cli" --bootstrap-server "$bootstrap" \
            --describe --topic "^${topic//./[.]}$")
        printf '%s\n' "$description"
        if ! verify_description "$description" "$partitions" "$rf"; then
            printf 'ERROR: %s requires %s partitions, RF=%s. Existing topic left untouched.\n' "$topic" "$partitions" "$rf" >&2
            return 1
        fi
    done
    # Empty databases may not emit any snapshot row before the adapter subscribes.
    if [[ -n "${CDC_TOPIC_PREFIX:-}" ]]; then
        for topic in products reservations; do
            local name="$CDC_TOPIC_PREFIX.public.$topic"
            if [[ ${VERIFY_ONLY:-0} != 1 ]]; then
                "$cli" --bootstrap-server "$bootstrap" --create --if-not-exists \
                    --topic "$name" --partitions 1 --replication-factor 1 \
                    --config cleanup.policy=delete --config retention.ms=-1 --config retention.bytes=-1
            fi
            description=$("$cli" --bootstrap-server "$bootstrap" --describe --topic "^${name//./[.]}$")
            verify_description "$description" 1 1 || { echo "Unexpected CDC topic $name" >&2; return 1; }
        done
    fi
    echo "TOPICS VERIFIED"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main "$@"
fi

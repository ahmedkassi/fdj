#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Usage: ./scripts/ingestion-performance.sh [record-count]
count=${1-100000}
if [[ $# -gt 1 || ! $count =~ ^[1-9][0-9]*$ ]]; then
    echo "Usage: $0 [positive record count]" >&2
    exit 2
fi

# Use a separate Compose project so cleanup only removes this run's data.
export COMPOSE_PROJECT_NAME="fdj-perf-$(date +%s)-$$"
export KAFKA_TOPIC=participations KAFKA_GROUP=draw-participation-service KAFKA_DLQ_TOPIC=participations-dlq
export MONGODB_DATABASE=fdj KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0'

cleanup() {
    if [[ -n ${app_pid:-} ]]; then
        kill "$app_pid" 2>/dev/null || true
        wait "$app_pid" || true
    fi
    rm -f "$app_log"
    docker compose down -v
}
kafka() {
    docker compose exec -T kafka "/opt/kafka/bin/kafka-$1.sh" --bootstrap-server localhost:9092 "${@:2}"
}

mvn -q -DskipTests package
app_log=$(mktemp)
trap cleanup EXIT
docker compose up -d --wait
docker compose exec -T mongodb mongosh --quiet "$MONGODB_DATABASE" --file /init.js
kafka topics --create --topic "$KAFKA_TOPIC" --partitions 1 --replication-factor 1
echo "Publishing $count records before starting the consumer..."
awk -v count="$count" 'BEGIN {
    for (i = 1; i <= count; i++)
        printf "{\"participationId\":\"p%d\",\"userId\":\"u%d\",\"drawId\":\"d1\",\"participatedAt\":\"2026-01-01T00:00:00Z\",\"winning\":%s}\n", i, i, (i % 2 ? "true" : "false")
}' | kafka console-producer --topic "$KAFKA_TOPIC"

java -Dquarkus.http.port=0 -jar target/quarkus-app/quarkus-run.jar > >(tee "$app_log") 2>&1 &
app_pid=$!

# The throttled consumer commits asynchronously. Wait for the entire backlog to be committed.
deadline=$((SECONDS + 600 + count / 1000))
until kafka consumer-groups --timeout 30000 --describe --group "$KAFKA_GROUP" |
    awk -v count="$count" -v topic="$KAFKA_TOPIC" '$2 == topic && $3 == 0 && $4 == count && $5 == count && $6 == 0 { ok=1 } END { exit !ok }'
do
    kill -0 "$app_pid"
    if (( SECONDS >= deadline )); then
        echo "Timed out waiting for partition 0 to commit offset $count" >&2
        exit 1
    fi
    sleep 1
done

docker compose exec -T mongodb mongosh --quiet "$MONGODB_DATABASE" --eval \
    "const stored = db.participations.countDocuments({}); print(stored); if (stored !== $count) quit(1)"
echo "PASS: $count participations stored and offset $count committed"

# Measure elapsed consumer time including gaps between batches.
awk -v expected="$count" -v limit="${KAFKA_MAX_POLL_RECORDS:-100}" '
function millis(timestamp, parts) {
    split(timestamp, parts, /[:,.]/)
    return ((parts[1] * 60 + parts[2]) * 60 + parts[3]) * 1000 + parts[4]
}
/ParticipationConsumer.*Batch received:/ {
    if (++received == 1) start = millis($2)
}
/ParticipationConsumer.*Batch finished:/ {
    finish = millis($2)
    total += $(NF-4)
    latency = $(NF-1) + 0
    if (!batches || latency < min) min = latency
    if (!batches || latency > max) max = latency
    batches++
}
END {
    if (total != expected || received != batches) {
        print "Incomplete batch logs, cannot calculate throughput" > "/dev/stderr"
        exit 1
    }
    duration = finish - start
    if (duration < 0) duration += 86400000
    print "========== PERFORMANCE REPORT =========="
    printf "Total records         : %d\n", total
    printf "Max batch size        : %d\n", limit
    printf "Total batches         : %d\n", batches
    printf "Total duration        : %d ms\n", duration
    printf "Min batch latency     : %d ms\n", min
    printf "Max batch latency     : %d ms\n", max
    print "Required throughput   : 1000 records/sec"
    if (duration > 0) {
        rate = total * 1000 / duration
        printf "Throughput            : %.2f records/sec\n", rate
        printf "Performance target    : %s\n", rate >= 1000 ? "PASS" : "FAIL"
    } else print "Throughput unavailable (below clock resolution)"
    print "========================================"
}' "$app_log"

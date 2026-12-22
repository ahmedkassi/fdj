#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Use a separate Compose project so cleanup only removes this run's data.
export COMPOSE_PROJECT_NAME="fdj-demo-$(date +%s)-$$"
export KAFKA_TOPIC=participations KAFKA_GROUP=draw-participation-service KAFKA_DLQ_TOPIC=participations-dlq
export MONGODB_DATABASE=fdj_demo KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0'

cleanup() {
    if [[ -n ${app_pid:-} ]]; then
        kill "$app_pid" 2>/dev/null || true
        wait "$app_pid" || true
    fi
    docker compose down -v
}
kafka() {
    docker compose exec -T kafka "/opt/kafka/bin/kafka-$1.sh" --bootstrap-server localhost:9092 "${@:2}"
}

mvn -q -DskipTests package
trap cleanup EXIT
trap "exit 130" INT TERM
docker compose up -d --wait
docker compose exec -T mongodb mongosh --quiet "$MONGODB_DATABASE" --file /init.js
kafka topics --create --topic "$KAFKA_TOPIC" --partitions 1 --replication-factor 1
kafka console-producer --topic "$KAFKA_TOPIC" <<'JSON'
{"participationId":"p1","userId":"u1","drawId":"d1","participatedAt":"2026-01-01T00:00:00Z","winning":true}
{"participationId":"p2","userId":"u2","drawId":"d1","participatedAt":"2026-01-01T00:00:00Z","winning":false}
{"participationId":"p3","userId":"u1","drawId":"d1","participatedAt":"2026-01-01T01:00:00Z","winning":false}
{"participationId":"p4","userId":"u2","drawId":"d1","participatedAt":"2026-01-01T02:00:00Z","winning":true}
JSON

port=${QUARKUS_HTTP_PORT:-3000}
base_url="http://localhost:$port"
java -Dquarkus.http.host=127.0.0.1 -Dquarkus.http.port="$port" -jar target/quarkus-app/quarkus-run.jar &
app_pid=$!

deadline=$((SECONDS + 60))
until curl -fs --max-time 3 "$base_url/draws/d1/statistics" |
    grep -Eq '"totalParticipations"[[:space:]]*:[[:space:]]*4[[:space:]]*[,}]'
do
    kill -0 "$app_pid"
    if (( SECONDS >= deadline )); then
        echo "Timed out waiting for four participations at $base_url/draws/d1/statistics" >&2
        exit 1
    fi
    sleep 1
done

cat <<LINKS

API ready on port $port. Open any of these links in your browser.

  $base_url/users/u1/participations
  $base_url/users/u1/statistics
  $base_url/draws/d1/winners
  $base_url/draws/d1/statistics

Press Ctrl+C to stop the application and remove the demo containers and data.
LINKS
wait "$app_pid"

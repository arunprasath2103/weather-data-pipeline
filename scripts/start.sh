#!/usr/bin/env bash
# Run from Ubuntu / WSL. Preserve an existing standalone broker and its offsets.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 scripts/setup.py
docker info >/dev/null
compose=(docker compose)
if docker container inspect kafka >/dev/null 2>&1; then
    owner=$(docker inspect --format '{{ index .Config.Labels "com.docker.compose.project" }}' kafka)
    if [[ "$owner" == "airflow" ]]; then
        compose+=(--profile broker)
    elif [[ -n "$owner" && "$owner" != "<no value>" ]]; then
        echo "A different Compose project owns kafka. See docs/operations.md." >&2
        exit 1
    else
        docker start kafka >/dev/null
    fi
else
    compose+=(--profile broker)
fi
"${compose[@]}" up -d
if ! docker network inspect airflow_default --format '{{range .Containers}}{{println .Name}}{{end}}' | grep -qx kafka; then
    docker network connect airflow_default kafka
fi
for attempt in {1..30}; do
    if docker exec kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:9092 --create --if-not-exists \
        --topic weather-data --partitions 1 --replication-factor 1; then
        echo "Kafka topic ready. Airflow opens at http://localhost:8080"
        exit 0
    fi
    sleep 2
done
echo "Kafka topic setup failed. Inspect docker logs kafka." >&2
exit 1

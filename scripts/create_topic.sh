#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# Create Kafka topic for the Stock Market Real-Time Pipeline
# Usage:
#   Local Docker: ./scripts/create_topic.sh
#   Prod (MSK):   KAFKA_ENV=prod KAFKA_BOOTSTRAP_SERVERS=<msk-brokers> ./scripts/create_topic.sh
# =============================================================================

KAFKA_ENV="${KAFKA_ENV:-local}"
KAFKA_TOPIC="${KAFKA_TOPIC:-stock-market-data}"
PARTITIONS="${KAFKA_PARTITIONS:-4}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-stock-kafka}"
BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

if [[ -n "${KAFKA_REPLICATION_FACTOR:-}" ]]; then
  REPLICATION_FACTOR="${KAFKA_REPLICATION_FACTOR}"
elif [[ "${KAFKA_ENV}" == "prod" ]]; then
  REPLICATION_FACTOR=3
else
  REPLICATION_FACTOR=1
fi

echo "Creating topic '${KAFKA_TOPIC}' (env=${KAFKA_ENV}, partitions=${PARTITIONS}, replication-factor=${REPLICATION_FACTOR})..."

if [[ "${KAFKA_ENV}" == "local" ]] && command -v docker >/dev/null 2>&1 && docker ps --format '{{.Names}}' | grep -q "^${KAFKA_CONTAINER}$"; then
  docker exec "${KAFKA_CONTAINER}" kafka-topics \
    --create \
    --if-not-exists \
    --bootstrap-server kafka:29092 \
    --topic "${KAFKA_TOPIC}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION_FACTOR}" \
    --config cleanup.policy=delete \
    --config retention.ms=86400000

  echo "Topic details:"
  docker exec "${KAFKA_CONTAINER}" kafka-topics \
    --describe \
    --bootstrap-server kafka:29092 \
    --topic "${KAFKA_TOPIC}"
else
  kafka-topics.sh \
    --create \
    --if-not-exists \
    --bootstrap-server "${BOOTSTRAP_SERVERS}" \
    --topic "${KAFKA_TOPIC}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION_FACTOR}" \
    --config cleanup.policy=delete \
    --config retention.ms=86400000

  echo "Topic details:"
  kafka-topics.sh \
    --describe \
    --bootstrap-server "${BOOTSTRAP_SERVERS}" \
    --topic "${KAFKA_TOPIC}"
fi

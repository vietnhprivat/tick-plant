#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-kafka:19092}"
KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh

for topic in "${KAFKA_TOPIC_QUOTES:-md.quotes}" "${KAFKA_TOPIC_TRADES:-md.trades}" derived.bars.1m derived.spreads.1m derived.features.10s derived.signals.10s; do
  "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions 6 \
    --replication-factor 1 \
    --config retention.ms=$((7 * 24 * 60 * 60 * 1000)) \
    --config retention.bytes=$((2 * 1024 * 1024 * 1024)) \
    --config segment.bytes=$((256 * 1024 * 1024)) \
    --config segment.ms=$((24 * 60 * 60 * 1000)) \
    --config cleanup.policy=delete \
    --config compression.type=producer \
    --config max.message.bytes=$((1024 * 1024)) \
    --config message.timestamp.type=CreateTime \
    --config min.insync.replicas=1
done

"$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVERS" --describe

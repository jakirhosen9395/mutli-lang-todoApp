#!/usr/bin/env bash
set -Eeuo pipefail

BOOT="kafka1:9092,kafka2:9092,kafka3:9092"

log(){ echo "[init] $*"; }

wait_brokers(){
  log "waiting for 3 brokers..."
  for i in {1..120}; do
    OUT=$(/opt/bitnami/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$BOOT" 2>/dev/null || true)
    CNT=$(echo "$OUT" | grep -c "id:")
    if [ "$CNT" -ge 3 ]; then log "brokers=$CNT"; return 0; fi
    sleep 2
  done
  log "brokers not ready"; return 1
}

wait_metadata(){
  log "waiting for metadata..."
  for i in {1..120}; do
    /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOT" --list >/dev/null 2>&1 && return 0
    sleep 2
  done
  log "metadata not ready"; return 1
}

create_topic(){
  t="$1"; p="$2"; rf="$3"
  log "create topic=$t p=$p rf=$rf"
  for j in 1 2 3; do
    /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOT" \
      --create --if-not-exists --topic "$t" --partitions "$p" --replication-factor "$rf" && return 0
    sleep 2
  done
  /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOT" --describe --topic "$t" >/dev/null 2>&1 && return 0
  log "failed to create $t"; return 0
}

wait_brokers || true
wait_metadata || true

create_topic "${KAFKA_TOPIC_AUTH_EVENTS:-auth.events}" 12 3
create_topic "${KAFKA_TOPIC_AUTH_AUDIT:-auth.audit}" 6 3
create_topic "${KAFKA_TOPIC_TODO_EVENTS:-todo.events}" 12 3
create_topic "${KAFKA_TOPIC_TODO_LIFECYCLE:-todo.lifecycle}" 12 3

/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOT" --alter \
  --topic "${KAFKA_TOPIC_TODO_LIFECYCLE:-todo.lifecycle}" \
  --add-config cleanup.policy=compact,segment.ms=604800000 || true

create_topic "${KAFKA_TOPIC_TODO_AUDIT:-todo.audit}" 6 3
create_topic "${KAFKA_TOPIC_ADMIN_AUDIT:-admin.audit}" 3 3

SUF="${KAFKA_DLQ_SUFFIX:-.dlq}"
create_topic "${KAFKA_TOPIC_AUTH_EVENTS:-auth.events}${SUF}" 3 3
create_topic "${KAFKA_TOPIC_AUTH_AUDIT:-auth.audit}${SUF}" 1 3
create_topic "${KAFKA_TOPIC_TODO_EVENTS:-todo.events}${SUF}" 3 3
create_topic "${KAFKA_TOPIC_TODO_AUDIT:-todo.audit}${SUF}" 1 3
create_topic "${KAFKA_TOPIC_ADMIN_AUDIT:-admin.audit}${SUF}" 1 3

log "topics ready"
exit 0


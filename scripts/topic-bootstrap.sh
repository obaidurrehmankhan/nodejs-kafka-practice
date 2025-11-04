#!/usr/bin/env bash
set -euo pipefail

BROKER="${KAFKA_BROKER:-localhost:9092}"

create_topic() {
  local topic="$1"
  local partitions="$2"
  local config="$3"
  kafka-topics --bootstrap-server "$BROKER" --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 1 --config "$config"
}

create_topic orders.events 6 "cleanup.policy=delete"
create_topic orders.events.retry 6 "cleanup.policy=delete"
create_topic orders.events.dlq 6 "cleanup.policy=delete"
create_topic payments.events 3 "cleanup.policy=delete"
create_topic inventory.events 3 "cleanup.policy=delete"
create_topic orders.state 3 "cleanup.policy=compact"

#!/usr/bin/env bash
# Grant access to one pre-created payment topic and an isolated consumer group.
set -euo pipefail

if [[ $# != 5 ]]; then
  echo "usage: $0 application_uuid shop_uuid publisher reader group" >&2
  exit 2
fi
application=$1 shop=$2 publisher=$3 reader=$4 group=$5
uuid='^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
for id in "$application" "$shop"; do
  if [[ ! $id =~ $uuid || $id == 00000000-0000-0000-0000-000000000000 ]]; then
    echo "expected a nonzero UUID in canonical lowercase form" >&2
    exit 2
  fi
done
for principal in "$publisher" "$reader"; do
  if [[ ! $principal =~ ^(CN=)?[A-Za-z0-9][A-Za-z0-9_.-]*$ || $principal == ANONYMOUS ]]; then
    echo "expected a literal principal or simple certificate CN" >&2
    exit 2
  fi
done
topic="payments.events.v2.$application.$shop"
dlq="$topic.$group.dlq"
if [[ $reader == "$publisher" || ! $group =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ || ${#dlq} -gt 249 ]]; then
  echo "expected distinct principals and a literal group fitting the Kafka topic length limit" >&2
  exit 2
fi

: "${KAFKA_BROKERS:?set the broker endpoints}"
: "${KAFKA_ADMIN_CONFIG:?set the admin client properties file}"
acl=(kafka-acls.sh --bootstrap-server "$KAFKA_BROKERS" --command-config "$KAFKA_ADMIN_CONFIG"
     --add --resource-pattern-type literal)
"${acl[@]}" --allow-principal "User:$publisher" --operation Write --topic "$topic"
"${acl[@]}" --allow-principal "User:$publisher" --operation IdempotentWrite --cluster
"${acl[@]}" --allow-principal "User:$reader" --operation Read --topic "$topic"
"${acl[@]}" --allow-principal "User:$reader" --operation Read --group "$group"
"${acl[@]}" --allow-principal "User:$reader" --operation Write --topic "$dlq"

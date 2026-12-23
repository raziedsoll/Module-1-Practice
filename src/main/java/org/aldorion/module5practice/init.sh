#!/usr/bin/env bash
set -euo pipefail

admin=(--bootstrap-server kafka-1:29092,kafka-2:29092,kafka-3:29092
       --command-config /config/client.properties)

for topic in topic-1 topic-2; do
  kafka-topics "${admin[@]}" --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 3
done

kafka-acls "${admin[@]}" --add --allow-principal User:CN=producer \
  --operation Write --operation Describe --topic topic-1 --topic topic-2
kafka-acls "${admin[@]}" --add --allow-principal User:CN=consumer \
  --operation Read --operation Describe --topic topic-1 --group module5-consumer
kafka-acls "${admin[@]}" --add --deny-principal User:CN=consumer \
  --operation Read --topic topic-2

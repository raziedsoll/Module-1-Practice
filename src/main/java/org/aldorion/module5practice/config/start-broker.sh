#!/usr/bin/env bash
set -euo pipefail

id=$1
port=$2

# При быстром перезапуске ZooKeeper ещё может хранить регистрацию прошлой сессии.
while zookeeper-shell zookeeper:2181 stat "/brokers/ids/$id" >/dev/null 2>&1; do
  if (( SECONDS >= 45 )); then
    echo "ZooKeeper не освободил broker.id=$id за 45 секунд" >&2
    exit 1
  fi
  sleep 2
done

exec kafka-server-start /config/server.properties \
  --override "broker.id=$id" \
  --override "advertised.listeners=INTERNAL://kafka-$id:29092,EXTERNAL://localhost:$port"

# Модуль 4. Практика 5. Debezium и Kafka Connect

- PostgreSQL хранит `users` и `orders`. При первом запуске [init.sql](src/main/java/org/aldorion/module4practice/postgres/init.sql) создаёт таблицы и добавляет 4 пользователя и 5 заказов.
- Debezium работает внутри Kafka Connect. Сначала он отправляет снимок таблиц, потом читает изменения из WAL. Kafka работает на одном узле в режиме KRaft.
- Java-консьюмер читает `practice-cdc.public.users` и `practice-cdc.public.orders` и выводит события в логи.
- JMX Exporter отдаёт метрики Kafka Connect и Debezium. Prometheus собирает их каждые 5 секунд, Grafana показывает графики.

## 1. Запусти стенд

Выполни из корня репозитория.

```bash
docker compose -f compose.cdc.yaml --profile cdc up -d --build
docker compose -f compose.cdc.yaml --profile cdc ps -a
curl -fsS http://localhost:18083/connectors/practice-postgres/status
```

### Как Compose запускает стенд

1. Kafka и PostgreSQL стартуют первыми. Kafka Connect ждёт, пока оба пройдут `healthcheck`, и запускает воркер с Debezium.
2. `register-connector` ждёт, пока ответит REST API Kafka Connect. Это контейнер на `curlimages/curl`. Он отправляет `postgres-connector.json` запросом `PUT /connectors/practice-postgres/config` и завершается с `Exited (0)`.
3. С профилем `cdc` после регистрации запускается Java-консьюмер. В ответе на запрос `/status` дождись `RUNNING` у коннектора и задачи `tasks[0]`.

Prometheus и Grafana стартуют параллельно. Prometheus собирает метрики с `connect:9876/metrics`, а Grafana загружает готовый дашборд и берёт данные из Prometheus.

Kafka UI запускается после Kafka. В кластере `cdc` открой **Topics**, выбери топик и перейди во вкладку **Messages**. Статус `practice-postgres` виден в разделе **Kafka Connect**. [Открыть Kafka UI](http://localhost:18080/).

## 2. Проверь CDC

```bash
docker logs -f module4-cdc-cdc-consumer-1
```

На чистом стенде в логах будет 9 событий с `"op":"r"`. Это начальный снимок. Оставь логи открытыми и зайди в PostgreSQL из другого терминала.

```bash
docker exec -it module4-cdc-postgres-1 psql -U practice -d practice
```

В `psql` добавь заказ, поменяй количество и удали его.

```sql
INSERT INTO orders (user_id, product_name, quantity) VALUES (1, 'CDC demo', 1);
UPDATE orders SET quantity = 3 WHERE user_id = 1 AND product_name = 'CDC demo';
DELETE FROM orders WHERE user_id = 1 AND product_name = 'CDC demo';
```

В топике заказов появятся `c`, `u`, `d` и tombstone с `value=null`. В событии обновления `quantity` меняется с `1` на `3`.

Проверь, что в публикации Debezium только `orders` и `users`.

```sql
SELECT tablename FROM pg_publication_tables WHERE pubname = 'practice_publication';
```

Выйди из `psql` через `\q` и посмотри топики Kafka.

```bash
docker exec module4-cdc-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Среди топиков с префиксом `practice-cdc.` должны быть только `users` и `orders`.

## 3. Проверь метрики

В [Prometheus](http://localhost:19090/targets) у `kafka-connect` должен быть статус `UP`. Открой [дашборд Grafana](http://localhost:13000/d/practice-postgres-cdc), вход `admin` / `practice`. Там видно число записей, скорость записи, задержку Debezium и состояние коннектора.

Повтори вставку, обновление и удаление заказа из шага 2. Счётчик вырастет на 4, на графике скорости появится всплеск. Поставь коннектор на паузу.

```bash
curl -fsS -X PUT http://localhost:18083/connectors/practice-postgres/pause
```

Дождись `0` у коннектора и его задачи. Экспортёр метрик остаётся на `1`. Возобнови работу, обе линии вернутся к `1`.

```bash
curl -fsS -X PUT http://localhost:18083/connectors/practice-postgres/resume
```
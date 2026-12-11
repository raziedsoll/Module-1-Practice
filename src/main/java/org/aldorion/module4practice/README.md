# Практическая работа 5. Debezium и мониторинг Kafka Connect

PostgreSQL записывает изменения в WAL с `wal_level=logical`. Debezium работает как source-коннектор внутри Kafka Connect. На первом запуске он делает снимок `public.users` и `public.orders`, затем читает подтверждённые транзакции через логический слот и отправляет изменения в Kafka. Java-консьюмер читает оба топика и печатает события в терминал.

В той же JVM JMX Exporter публикует метрики Kafka Connect и Debezium. Prometheus собирает их каждые 5 секунд, Grafana строит графики по данным Prometheus. В работе использованы подходы из уроков «Захват изменений PostgreSQL с Debezium» и «Оптимизация Source JDBC коннектора». [Документация Debezium](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html), [метрики Kafka Connect](https://kafka.apache.org/42/operations/monitoring/#connect), [JMX Exporter](https://prometheus.github.io/jmx_exporter/1.4.0/deployment/modes/).

## Запуск

Понадобятся Docker с Compose v2 для стенда и Java 21 для консьюмера. При первой сборке Docker скачает готовый образ Kafka Connect с PostgreSQL-коннектором Debezium и агент из опубликованного релиза JMX Exporter.

Запустите из корня репозитория в отдельном терминале. Следующие команды `docker compose` выполняйте из этой же папки модуля.

```bash
cd src/main/java/org/aldorion/module4practice
docker compose up -d --build
docker compose ps -a
```

`register-connector` применяет JSON через `PUT /connectors/practice-postgres/config` после запуска воркера. Дождитесь статуса `Exited (0)` у этого контейнера. Kafka работает с одним брокером в режиме KRaft. В ней хранятся CDC-события, а в служебных топиках `practice-connect-*` Kafka Connect хранит свои настройки, позиции чтения и статусы задач.

| Компонент | Адрес с компьютера | Назначение |
| --- | --- | --- |
| PostgreSQL | `docker compose exec postgres psql -U practice -d practice` | Таблицы, тестовые данные, публикация и WAL |
| Kafka | `localhost:19092` | Брокер для Java-консьюмера. Внутри Compose воркер использует `kafka:29092` |
| Kafka Connect | <http://localhost:18083> | REST API и выполнение задачи Debezium |
| JMX Exporter | <http://localhost:19876/metrics> | Метрики воркера и Debezium |
| Prometheus | <http://localhost:19090/targets> | Сбор и хранение метрик |
| Grafana | <http://localhost:13000/d/practice-postgres-cdc> | Дашборд «PostgreSQL CDC в Kafka». Вход `admin` / `practice` |

## Настройки Debezium

Файл [postgres-connector.json](connect/postgres-connector.json) содержит тело запроса регистрации. Для учебного подключения используются база `practice` и одноимённые пользователь и пароль. Воркер применяет JSON-конвертеры для ключа и значения.

| Параметр | Как используется |
| --- | --- |
| `plugin.name=pgoutput`, `slot.name=practice_slot` | PostgreSQL декодирует WAL встроенным плагином. Именованный слот удерживает необходимые записи WAL между чтениями |
| `publication.name=practice_publication`, `publication.autocreate.mode=disabled` | [init.sql](postgres/init.sql) создаёт публикацию только для `public.users` и `public.orders` |
| `table.include.list` | Регулярные выражения `public\.users` и `public\.orders` ограничивают захват этими двумя таблицами |
| `snapshot.mode=initial` | При первом запуске без сохранённой позиции снимает данные таблиц, затем начинает потоковое чтение WAL |
| `tasks.max=1`, `topic.prefix=practice-cdc` | Одна задача пишет в `practice-cdc.public.users` и `practice-cdc.public.orders`. У каждого топика одна партиция и коэффициент репликации `1` |
| `*.converter.schemas.enable=false` | В сообщении сохраняются поля Debezium `before`, `after`, `op` и `source` в JSON без обёртки `schema`/`payload` |
| `tombstones.on.delete=true` | После события `d` приходит запись с тем же ключом и пустым значением (`null`). `REPLICA IDENTITY FULL` даёт полное состояние строки до обновления или удаления |

## Проверка CDC

1. Проверьте конфигурацию и состояние коннектора через REST. Дождитесь `RUNNING` у `connector` и у задачи `tasks[0]`. Если задача завершилась с ошибкой, ответ содержит поле `trace`, а `docker compose logs connect register-connector` покажет логи запуска.

   ```bash
   curl -fsS http://localhost:18083/connectors/practice-postgres/status
   docker compose exec postgres psql -U practice -d practice -c \
     "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'practice_publication' ORDER BY tablename;"
   ```

2. Запустите Java-консьюмера **из корня репозитория** в другом терминале. Он начинает чтение с начала доступной истории при каждом запуске. Для другого адреса брокера можно задать переменную `KAFKA_BOOTSTRAP_SERVERS`.

   ```bash
   ./mvnw -q spring-boot:run -Dspring-boot.run.main-class=org.aldorion.module4practice.CdcConsumer
   ```

   На чистом стенде в терминале должны появиться четыре события из `practice-cdc.public.users` и пять из `practice-cdc.public.orders` с `"op":"r"`. Это снимок строк из `init.sql`. Каждая строка вывода содержит топик, партицию, offset, ключ и значение.

3. Оставьте Java-консьюмера работающим. Выполните в терминале с Compose вставку, обновление и удаление заказа, затем вставку в третью таблицу для проверки фильтра.

   ```bash
   docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U practice -d practice <<'SQL'
   INSERT INTO public.orders (user_id, product_name, quantity)
   VALUES (1, 'CDC demo', 1) RETURNING id AS order_id \gset

   UPDATE public.orders SET quantity = 3 WHERE id = :order_id;
   DELETE FROM public.orders WHERE id = :order_id;

   CREATE TABLE IF NOT EXISTS public.cdc_ignored (id SERIAL PRIMARY KEY);
   INSERT INTO public.cdc_ignored DEFAULT VALUES;
   SQL
   ```

   В `practice-cdc.public.orders` появятся `c`, `u`, `d` и tombstone. В событии `u` поле `quantity` меняется с `1` на `3`, а в `d` поле `after` равно `null`. Проверьте список топиков. Среди топиков с префиксом `practice-cdc.` должны быть только `users` и `orders`.

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
   ```

## Проверка мониторинга

1. Откройте [Prometheus Targets](http://localhost:19090/targets). У `kafka-connect` с адресом `connect:9876` будет статус `UP`.
2. Откройте [дашборд Grafana](http://localhost:13000/d/practice-postgres-cdc). Compose подключает Prometheus и загружает дашборд при запуске Grafana. Для короткой проверки выберите последние 5 минут.
3. Повторите SQL из проверки CDC после первого сбора метрик. Счётчик `kafka_connect_source_records_written_total` вырастет на 4 записи, график скорости покажет всплеск на минутном окне. При простое скорость вернётся к нулю. `debezium_postgres_lag_milliseconds` показывает разницу между временем изменения в PostgreSQL и временем его обработки Debezium. При простое график сохраняет последнее измерение.
4. Поставьте коннектор на паузу и дождитесь одного-двух циклов сбора метрик. На графике «Состояние Kafka Connect и Debezium» экспортёр останется на `1`, а коннектор и задача перейдут на `0`. Затем возобновите коннектор и проверьте возврат обеих линий к `1`.

   ```bash
   curl -fsS -X PUT http://localhost:18083/connectors/practice-postgres/pause
   # После проверки графика
   curl -fsS -X PUT http://localhost:18083/connectors/practice-postgres/resume
   ```

## Остановка и повторный запуск

Остановите консьюмер через `Ctrl+C`, затем выполните `docker compose down` в папке модуля. Именованные тома сохранят PostgreSQL, топики Kafka и историю мониторинга. Данные из `init.sql` загружаются при создании пустого тома PostgreSQL. Чтобы начать с чистого стенда, `docker compose down -v` удалит все тома этой практики вместе с их данными.

Если при запуске в логах контейнеров появляется `No space left on device`, проверьте свободное место на диске Docker Desktop. Именованные тома хранятся на его внутреннем диске.

# Сертификаты

Для каждого брокера и клиента подготовил два хранилища в [certs](src/main/java/org/aldorion/module5practice/certs/).

- `keystore.p12` содержит закрытый ключ и цепочку сертификатов. С их помощью брокер или клиент подтверждает свою личность.
- `truststore.p12` содержит сертификат общего центра сертификации (CA). По нему проверяется сертификат второй стороны.

** ⚠️ Для запуска ничего генерировать не нужно. Тут просто предоставлен пример команды для запуска**. Для перевыпуска сертификатов нужны OpenSSL 3 и `keytool` из JDK.

```bash
bash src/main/java/org/aldorion/module5practice/generate-certs.sh
```

# Проверка

За основу взял кластер из первого модуля с ZooKeeper и тремя брокерами. Настроил SSL для [брокеров](src/main/java/org/aldorion/module5practice/config/server.properties) и [клиентов](src/main/java/org/aldorion/module5practice/config/client.properties). У продюсера и консьюмера разные сертификаты и права.

| Топик     | Продюсер | Консьюмер        |
|-----------|----------|------------------|
| `topic-1` | Пишет    | Читает           |
| `topic-2` | Пишет    | Чтение запрещено |

## 1. Запусти стенд

Открой **два терминала** в корне проекта, где лежит [compose.security.yaml](compose.security.yaml). Для проверки нужен только Docker Compose. Сертификаты уже есть в [certs](src/main/java/org/aldorion/module5practice/certs/).

В **первом терминале** выполни команды по порядку.

```bash
docker compose -f compose.security.yaml up -d
docker compose -f compose.security.yaml wait init
docker compose -f compose.security.yaml ps -a
```

В выводе `ps -a` проверь, что у `zookeeper`, `kafka-1`, `kafka-2` и `kafka-3` статус `healthy`, а у `init` — `Exited (0)`.

### Как Compose запускает стенд

1. ZooKeeper стартует первым. Когда он проходит `healthcheck`, параллельно запускаются три брокера Kafka.
2. `init` ждёт готовности всех брокеров и запускает [init.sh](src/main/java/org/aldorion/module5practice/init.sh). Скрипт от имени администратора создаёт оба топика и настраивает ACL.
3. Консольные клиенты `producer` и `consumer` вынесены в профиль `cli`. Их запускаем вручную через `docker compose run` на следующих шагах.

## 2. Проверь запись и чтение в topic-1

**Первый терминал.** Запусти консьюмера и оставь его работать.

```bash
docker compose -f compose.security.yaml run --rm consumer --topic topic-1
```

Если топик пустой, консьюмер просто ждёт. Если уже запускал стенд, он сначала выведет старые сообщения.

**Второй терминал.** Отправь сообщение.

```bash
echo 'Заказ 123 создан' | docker compose -f compose.security.yaml run --rm -T producer --topic topic-1
```

**Вернись в первый терминал.** Там должна появиться новая строка.

```text
Заказ 123 создан
```

Можешь поменять номер заказа во втором терминале и отправить ещё одно сообщение. Когда увидишь его в первом терминале, останови консьюмера через `Ctrl+C`.

## 3. Проверь запись в topic-2

Дальше всё делаем **во втором терминале**. У консьюмера нет прав на чтение `topic-2`, поэтому запись проверим по смещениям (offset) в партициях.

**До отправки** посмотри смещения от имени администратора.

```bash
docker compose -f compose.security.yaml run --rm --no-deps --entrypoint kafka-get-offsets init \
  --bootstrap-server kafka-1:29092 --command-config /config/client.properties --topic topic-2
```

На пустом топике увидишь три строки. Среднее число — номер партиции, последнее — смещение.

```text
topic-2:0:0
topic-2:1:0
topic-2:2:0
```

**Отправь одно сообщение** и ещё раз посмотри смещения.

```bash
echo 'Заказ 123 оплачен' | docker compose -f compose.security.yaml run --rm -T producer --topic topic-2

docker compose -f compose.security.yaml run --rm --no-deps --entrypoint kafka-get-offsets init \
  --bootstrap-server kafka-1:29092 --command-config /config/client.properties --topic topic-2
```

В одной из трёх строк последнее число должно увеличиться на 1. У меня сообщение попало в партицию 1.

```text
topic-2:0:0
topic-2:1:1
topic-2:2:0
```

При повторной проверке сравни значения до и после отправки. Начальные смещения могут быть больше нуля.

## 4. Проверь запрет чтения из topic-2

Теперь попробуй прочитать `topic-2` тем же консьюмером, который читал `topic-1`.

```bash
docker compose -f compose.security.yaml run --rm consumer --topic topic-2 --timeout-ms 10000
```

**Здесь ожидаем ошибку.** В конце вывода должны быть эти строки.

```text
org.apache.kafka.common.errors.TopicAuthorizationException: Not authorized to access topics: [topic-2]
Processed a total of 0 messages
```

На прошлом шаге убедились, что сообщение записалось. Теперь Kafka отказала консьюмеру в чтении. Если вместо `TopicAuthorizationException` получили таймаут, проверка не пройдена.

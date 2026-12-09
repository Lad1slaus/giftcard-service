# GiftCard Service

Java 21 REST API для подарочных карт. Два одновременных списания по 80 с карты на 100 дают один успешный ответ и остаток 20. Повтор с тем же ключом возвращает исходную операцию.

Spring Boot, PostgreSQL, Flyway, Kafka и Testcontainers.

[Запуск](#запуск) · [Запросы к API](#запросы) · [Доставка события](#kafka-и-transactional-outbox) · [Проверки](#тесты)

## Запуск

Из корня репозитория с запущенным Docker и Docker Compose v2:

```sh
docker compose up --build -d
```

API доступен на `http://localhost:8080` после запуска приложения и применения миграций Flyway. Команда `docker compose logs -f app` покажет состояние запуска. `docker compose down` останавливает сервис и сохраняет данные.

Откройте [демо](http://localhost:8080/demo/index.html), чтобы выпустить карту вручную или проверить два сценария. После запуска сценария видны HTTP-статусы, итоговый баланс и сохранённый журнал. Нажмите на строку операции, чтобы увидеть её ID.

## Запросы

Суммы передаются целым положительным числом в условных единицах. Примеры рассчитаны на Bash или Git Bash. Скопируйте `id` из ответа на первый запрос в переменную `CARD_ID`.

```sh
# Выпустить карту с балансом 100. Ответ 201 и заголовок Location.
curl -i -X POST http://localhost:8080/cards \
  -H 'Content-Type: application/json' -d '{"amount":100}'

CARD_ID='<id из ответа>'

# Проверить текущий баланс.
curl -i "http://localhost:8080/cards/$CARD_ID"

# Списать 80. Повтор всей команды вернёт исходную операцию.
curl -i -X POST "http://localhost:8080/cards/$CARD_ID/redemptions" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-purchase-001' -d '{"amount":80}'

# История от новых операций к старым, включая выпуск карты.
curl -i "http://localhost:8080/cards/$CARD_ID/operations?limit=20&offset=0"
```

Успешное списание возвращает `200 OK` с полями `id`, `type`, `amount`, `balanceAfter` и `occurredAt`. Размер страницы истории по умолчанию 50, максимум 100. Ошибки используют формат Problem Details.

| HTTP | Условие |
| --- | --- |
| `400` | Неверная сумма или UUID, недопустимый ключ списания или параметры истории |
| `404` | Карта отсутствует |
| `409` | Недостаточный баланс (`INSUFFICIENT_BALANCE`) или тот же ключ с другой суммой (`IDEMPOTENCY_KEY_REUSED`) |

### Конкурентное списание и повтор запроса

PostgreSQL блокирует строку карты через `SELECT ... FOR UPDATE`. Проверка ключа, проверка остатка, запись нового баланса и запись операции выполняются в одной транзакции. Второй запрос к той же карте ждёт завершения первого и читает актуальный остаток.

`Idempotency-Key` обязателен для списания. Допустимы от 1 до 128 символов из `A–Z`, `a–z`, `0–9`, `.`, `_`, `:` и `-`. Ключ уникален в пределах карты и записывается при успешном списании. Повтор с тем же ключом и суммой возвращает исходные поля операции, включая остаток на момент списания. Новый ключ обозначает новое списание.

## Kafka и transactional outbox

```mermaid
sequenceDiagram
    participant Client as Клиент
    participant API as REST API
    participant PG as PostgreSQL
    participant Worker as Обработчик outbox
    participant Kafka
    Client->>API: Списать 80 с новым ключом
    API->>PG: Одна транзакция: баланс, операция, CardRedeemed
    PG-->>API: COMMIT
    API-->>Client: HTTP 200, остаток 20
    Worker->>PG: Прочитать ожидающее событие
    Worker-xKafka: Брокер недоступен
    Note over Worker,PG: published_at остаётся пустым
    Worker->>Kafka: Повторная отправка CardRedeemed
    Kafka-->>Worker: Подтверждение
    Worker->>PG: Записать published_at
```

При списании одна транзакция PostgreSQL обновляет баланс, сохраняет операцию и добавляет событие `CardRedeemed` в таблицу `redemption_outbox`. Фоновый обработчик читает зафиксированные события через `FOR UPDATE SKIP LOCKED` и отправляет их в топик `giftcard.events`. Ключ сообщения — UUID карты. JSON содержит `eventId` (UUID операции), `type`, `schemaVersion`, `cardId`, `amount`, `balanceAfter` и `occurredAt`.

Если Kafka недоступна, успешное списание уже сохранено и API возвращает `200 OK`. Строка outbox остаётся без `published_at`. Обработчик повторяет попытку и проставляет эту дату после подтверждения Kafka. Если приложение упадёт после подтверждения Kafka, но до фиксации `published_at`, событие может прийти повторно с тем же `eventId`. Это доставка *at least once*. Потребитель может использовать `eventId` для дедупликации.

Чтобы увидеть это в Compose, остановите Kafka, выполните списание с новым ключом, а затем запустите брокер снова:

```sh
docker compose stop kafka
# Выполните списание с новым ключом на карте с достаточным остатком.
docker compose start kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic giftcard.events --from-beginning
```

Compose включает обработчик автоматически. При отдельном запуске приложения он включается через `OUTBOX_ENABLED=true`; адрес и топик задаются через `KAFKA_BOOTSTRAP_SERVERS` и `KAFKA_TOPIC`.

## Тесты

```sh
mvn verify
```

Нужны JDK 21, Maven и доступный Docker. GitHub Actions выполняет ту же команду. Тесты API отправляют HTTP-запросы в приложение с PostgreSQL в Testcontainers.

- Два запроса по 80 одновременно ждут блокировку карты с балансом 100. После её снятия один получает `200`, второй `409`, итоговый остаток равен 20.
- Клиент списывает 30, совершает ещё одну покупку на 10 и повторяет первый запрос. На карте достаточно средств для повторного списания, но клиент получает исходную операцию, а остаток остаётся 60.
- При временной остановке Kafka списание сохраняется и событие остаётся в outbox. После восстановления брокера тест считывает событие из Kafka.
- При откате транзакции списания восстанавливается баланс и исчезают записи списания и outbox.

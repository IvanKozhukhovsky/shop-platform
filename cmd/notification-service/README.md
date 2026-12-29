# Notification Service

Сервис для отправки уведомлений о событиях заказов.

## Доставка по магазинам

В режиме [магазинов v2](../../docs/STORES_V2.md#доставка-событий) задайте `NOTIFICATION_RECIPIENTS_FILE` и уберите `WEBHOOK_URLS`. В файле укажите каждую обслуживаемую пару ровно один раз. Для отключения доставки оставьте для пары пустой массив `webhook_urls`. Каждый адрес должен быть уникальным HTTPS URL без встроенных учётных данных, параметров запроса и фрагмента. В production для Kafka требуется mTLS.

Перед переходом завершите обработку старых доставок `pending` и `failed` и проверьте старую очередь ошибок. Сервис проверяет принадлежность заказа при получении события из `orders.events`. Событие `order.created` закрепляет владельца заказа. События `order.confirmed`, `order.failed` и `order.cancelled` создают только записи для вебхуков своего магазина. Тестовый HTTP API и техническая доставка `email` доступны только в старом режиме.

После изменения списка адресов перезапустите все экземпляры с одним файлом. При повторной доставке сервис заново проверит текущие права получателя. Отозванный адрес и перенаправление HTTP переводят доставку в `dead_letter`. Повтор исходного события не добавляет новых получателей. Для защиты от повторного эффекта при потере ответа получатель должен сохранять `Idempotency-Key`.

Далее описан запуск отдельного контура v1 без `NOTIFICATION_RECIPIENTS_FILE`.

## Функциональность

- Подписка на события `order.confirmed`, `order.failed` и `order.cancelled` из Kafka (топик `orders.events`)
- Логирование всех уведомлений
- Отправка webhook'ов (если указаны URL)
- Dead-letter queue для неудачных доставок
- Автоматические ретраи с экспоненциальной задержкой (до 5 повторов)
- Метрики Prometheus
- REST API для тестирования webhook'ов

## Запуск

### Требования

- PostgreSQL (схема `notifications`)
- Kafka (топик `orders.events`)
- Go 1.24+

### Переменные окружения

```bash
# Порт HTTP сервера
PORT=8086

# URL подключения к БД (5433 — порт Postgres на хосте при task infra:up)
DATABASE_URL=postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=notifications

# Kafka brokers (через запятую)
KAFKA_BROKERS=localhost:9092

# Kafka consumer group ID
KAFKA_GROUP_ID=notification-service

# Webhook URLs для отправки уведомлений (через запятую, опционально)
WEBHOOK_URLS=http://example.com/webhook1,http://example.com/webhook2

# Уровень логирования
LOG_LEVEL=info
```

### Миграции БД

```bash
migrate -path infra/sql/notifications -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=notifications" up
```

### Запуск сервиса

```bash
go run ./cmd/notification-service
```

или

```bash
go build -o bin/notification-service ./cmd/notification-service
./bin/notification-service
```

## API

### Health Check

```bash
GET /health
```

### Metrics (Prometheus)

```bash
GET /metrics
```

### Тестирование Webhook

```bash
POST /api/v1/webhooks/test
Content-Type: application/json

{
  "url": "http://example.com/webhook",
  "payload": {
    "order_id": "123e4567-e89b-12d3-a456-426614174000",
    "status": "confirmed",
    "total_cents": 129900
  }
}
```

## Метрики

- `notification_total` - общее количество полученных уведомлений
- `notification_sent_total` - успешно отправленные уведомления
- `notification_failed_total` - неудачные отправки
- `notification_dead_letter_total` - уведомления в dead-letter queue
- `notification_duration_seconds` - длительность обработки уведомления
- `notification_webhook_calls_total` - общее количество вызовов webhook'ов
- `notification_webhook_errors_total` - ошибки при вызове webhook'ов
- `notification_retries_total` - количество повторных попыток

## Структура БД

### Таблица `notifications.deliveries`

Хранит историю доставки уведомлений:
- `id` - UUID записи
- `type` - тип доставки (email/webhook)
- `event_type` - тип события
- `event_id` - ID события из Kafka
- `aggregate_id` - ID агрегата (order_id)
- `payload` - JSON payload события
- `status` - статус (pending/sent/failed/dead_letter)
- `retry_count` - количество попыток
- `last_error` - последняя ошибка (если есть)
- `webhook_url` - URL webhook'а (если тип webhook)
- `next_attempt_at` - момент, с которого воркер может забрать запись
- `claim_id` - идентификатор текущей попытки

### Таблица `notifications.dead_letter_queue`

Хранит неудачные доставки после исчерпания попыток:
- `id` - UUID записи
- `delivery_id` - ссылка на delivery
- `original_payload` - оригинальный payload
- `error_message` - сообщение об ошибке
- `retry_count` - количество попыток на момент попадания в DLQ

## Поведение

1. Сервис подписывается на топик `orders.events` и обрабатывает только события `order.confirmed`, `order.failed` и `order.cancelled`
2. Перед подтверждением Kafka сервис атомарно создаёт запись `email` для логирования и по одной записи `webhook` на каждый адрес из `WEBHOOK_URLS`. Ключ уникальности объединяет ID события, тип доставки и адрес. Повтор события сохраняет статус существующих доставок.
3. Воркер каждую секунду выбирает готовые записи `pending` и `failed`. При остановке процесса запись снова доступна через минуту.
4. Каждый запрос содержит `X-Event-ID` и стабильный `Idempotency-Key` с ID доставки. Если получатель принял запрос, но ответ потерялся, получатель может исключить повторный эффект по этому ключу.
5. Временные ошибки вызывают до пяти повторов для конкретного адреса с задержками 1, 2, 4, 8 и 16 секунд.
6. После исчерпания повторов или ответа HTTP 4xx, кроме 408, 425 и 429, сервис одной транзакцией сохраняет запись в очереди недоставленных уведомлений и переводит доставку в `dead_letter`.

## Примеры

### Локальный запуск с одним webhook

```bash
export PORT=8086
export DATABASE_URL="postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=notifications"
export KAFKA_BROKERS=localhost:9092
export WEBHOOK_URLS=http://localhost:9000/webhook
export LOG_LEVEL=debug

go run ./cmd/notification-service
```


# Notification Service

Сервис для отправки уведомлений о событиях заказов.

## Функциональность

- Подписка на события `order.confirmed` и `order.failed` из Kafka (топик `orders.events`)
- Логирование всех уведомлений
- Отправка webhook'ов (если указаны URL)
- Dead-letter queue для неудачных доставок
- Автоматические ретраи с экспоненциальной задержкой (до 5 попыток)
- Метрики Prometheus
- REST API для тестирования webhook'ов

## Запуск

### Требования

- PostgreSQL (схема `notifications`)
- Kafka (топик `orders.events`)
- Go 1.21+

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

### Таблица `notifications.dead_letter_queue`

Хранит неудачные доставки после исчерпания попыток:
- `id` - UUID записи
- `delivery_id` - ссылка на delivery
- `original_payload` - оригинальный payload
- `error_message` - сообщение об ошибке
- `retry_count` - количество попыток на момент попадания в DLQ

## Поведение

1. Сервис подписывается на топик `orders.events` и обрабатывает только события `order.confirmed` и `order.failed`
2. Для каждого события создается запись в `deliveries` со статусом `pending`
3. Уведомление логируется в структурированный лог
4. Если указаны `WEBHOOK_URLS`, для каждого URL создается отдельная запись и отправляется webhook
5. При неудаче отправки запись обновляется, счетчик попыток увеличивается
6. Фоновый воркер каждые 30 секунд проверяет pending доставки и повторяет попытки
7. После 5 неудачных попыток запись перемещается в dead-letter queue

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


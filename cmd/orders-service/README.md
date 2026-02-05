# Orders Service

Сервис управления заказами с реализацией саги для обработки жизненного цикла заказа.

## Функциональность

- Создание заказов
- Чтение заказов по ID
- Отмена заказов
- Подписка на события inventory.* и payments.*
- Outbox паттерн для гарантированной доставки событий
- Сага для координации процесса: резервирование → авторизация → capture → подтверждение

## REST API

### POST /api/v1/orders
Создание нового заказа.

**Заголовки:**
- `X-User-ID`: UUID пользователя (устанавливается gateway)

**Тело запроса:**
```json
{
  "items": [
    {
      "product_id": "550e8400-e29b-41d4-a716-446655440000",
      "qty": 2
    }
  ]
}
```

**Ответ:** 201 Created
```json
{
  "id": "...",
  "user_id": "...",
  "status": "pending",
  "total_cents": 129900,
  "items": [...],
  "created_at": "...",
  "updated_at": "..."
}
```

### GET /api/v1/orders/{id}
Получение заказа по ID.

**Ответ:** 200 OK с данными заказа или 404 Not Found

### POST /api/v1/orders/{id}/cancel
Отмена заказа.

**Ответ:** 204 No Content

## Конфигурация

Переменные окружения:

- `PORT` - порт сервиса (по умолчанию: 8084)
- `DATABASE_URL` - URL подключения к БД (по умолчанию: postgres://postgres:postgres@localhost:5432/shop?sslmode=disable&search_path=orders)
- `KAFKA_BROKERS` - список брокеров Kafka через запятую (по умолчанию: localhost:9092)
- `KAFKA_GROUP_ID` - ID consumer group (по умолчанию: orders-service)
- `KAFKA_TOPIC` - топик для публикации событий (по умолчанию: orders.events)
- `PAYMENT_SERVICE_URL` - URL сервиса платежей (по умолчанию: http://localhost:8085)
- `CATALOG_SERVICE_URL` - URL сервиса каталога (по умолчанию: http://localhost:8083)
- `LOG_LEVEL` - уровень логирования (по умолчанию: info)
- `OUTBOX_BATCH_SIZE` - размер батча для обработки outbox (по умолчанию: 10)
- `OUTBOX_INTERVAL` - интервал обработки outbox (по умолчанию: 5s)

## События

### Публикуемые события (orders.events):
- `order.created` - заказ создан
- `order.confirmed` - заказ подтвержден
- `order.cancelled` - заказ отменен
- `order.failed` - заказ не выполнен

### Подписывается на события:
- `inventory.events`:
  - `inventory.reserved` - резервирование успешно
  - `inventory.insufficient` - недостаточно товара
- `payments.events`:
  - `payment.authorized` - платеж авторизован
  - `payment.captured` - платеж захвачен
  - `payment.failed` - платеж не прошел

## Алгоритм саги

1. Создание заказа → публикация `order.created`
2. Inventory подписывается на `order.created` → пытается резервировать
3. При успехе → `inventory.reserved` → orders-service авторизует платеж
4. При неудаче → `inventory.insufficient` → заказ помечается как failed
5. После `payment.authorized` → orders-service вызывает capture
6. После `payment.captured` → заказ подтверждается (`order.confirmed`)
7. При ошибке платежа → заказ помечается как failed, резервирование освобождается

## Метрики

- `orders_created_total` - количество созданных заказов
- `orders_confirmed_total` - количество подтвержденных заказов
- `orders_failed_total` - количество неудачных заказов
- `orders_cancelled_total` - количество отмененных заказов
- `orders_request_duration_seconds` - длительность обработки запросов

## Запуск

```bash
go run ./cmd/orders-service
```

Или с docker-compose:
```bash
docker-compose up orders-service
```


# Inventory Service

Сервис управления остатками товаров и резервированием для e-commerce платформы.

## Функциональность

- Управление остатками товаров (увеличение/уменьшение)
- Резервирование товаров под заказы
- Освобождение резерваций
- Подписка на события `order.created` из Kafka
- Публикация событий: `stock.adjusted`, `stock.reserved`, `stock.released`, `stock.insufficient`
- Поддержка идемпотентности запросов через заголовок `Idempotency-Key`
- Метрики Prometheus для мониторинга

## API Endpoints

### POST /api/v1/stocks/adjust

Корректировка остатков товара.

**Заголовки:**
- `Idempotency-Key` (опционально) - ключ идемпотентности
- `X-Trace-Id` (опционально) - ID трассировки

**Запрос:**
```json
{
  "product_id": "550e8400-e29b-41d4-a716-446655440000",
  "delta": 10
}
```

**Ответ (200 OK):**
```json
{
  "product_id": "550e8400-e29b-41d4-a716-446655440000",
  "qty": 100
}
```

### POST /api/v1/reservations

Создание резервации для заказа.

**Заголовки:**
- `Idempotency-Key` (опционально) - ключ идемпотентности
- `X-Trace-Id` (опционально) - ID трассировки

**Запрос:**
```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "items": [
    {
      "product_id": "550e8400-e29b-41d4-a716-446655440001",
      "qty": 5
    },
    {
      "product_id": "550e8400-e29b-41d4-a716-446655440002",
      "qty": 3
    }
  ]
}
```

**Ответ (201 Created):**
```json
[
  {
    "id": "550e8400-e29b-41d4-a716-446655440010",
    "order_id": "550e8400-e29b-41d4-a716-446655440000",
    "product_id": "550e8400-e29b-41d4-a716-446655440001",
    "qty": 5,
    "status": "reserved",
    "created_at": "2025-01-31T10:15:00Z",
    "updated_at": "2025-01-31T10:15:00Z"
  },
  {
    "id": "550e8400-e29b-41d4-a716-446655440011",
    "order_id": "550e8400-e29b-41d4-a716-446655440000",
    "product_id": "550e8400-e29b-41d4-a716-446655440002",
    "qty": 3,
    "status": "reserved",
    "created_at": "2025-01-31T10:15:00Z",
    "updated_at": "2025-01-31T10:15:00Z"
  }
]
```

**Ошибки:**
- `409 Conflict` - недостаточно товара на складе или запрос уже обрабатывается (идемпотентность)

### DELETE /api/v1/reservations/{id}

Освобождение резервации.

**Заголовки:**
- `X-Trace-Id` (опционально) - ID трассировки

**Ответ:** `204 No Content`

**Ошибки:**
- `404 Not Found` - резервация не найдена

## Запуск

### Локально

```bash
# Переменные окружения (опционально)
export PORT=8083
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/shop?sslmode=disable&search_path=inventory"
export KAFKA_BROKERS="localhost:9092"
export KAFKA_GROUP_ID="inventory-service"
export LOG_LEVEL="info"

# Запуск
go run cmd/inventory-service/main.go
```

### Docker Compose

Сервис должен быть добавлен в `docker-compose.yml`:

```yaml
inventory-service:
  build:
    context: .
    dockerfile: cmd/inventory-service/Dockerfile
  environment:
    PORT: 8083
    DATABASE_URL: postgres://postgres:postgres@postgres:5432/shop?sslmode=disable&search_path=inventory
    KAFKA_BROKERS: kafka:29092
    KAFKA_GROUP_ID: inventory-service
  ports:
    - "8083:8083"
  depends_on:
    - postgres
    - kafka
```

## Примеры запросов

### HTTPie

```bash
# Увеличить остаток товара на 10
http POST http://localhost:8083/api/v1/stocks/adjust \
  product_id=550e8400-e29b-41d4-a716-446655440000 \
  delta:=10 \
  Idempotency-Key:550e8400-e29b-41d4-a716-446655440100

# Создать резервацию
http POST http://localhost:8083/api/v1/reservations \
  order_id=550e8400-e29b-41d4-a716-446655440000 \
  items:='[{"product_id":"550e8400-e29b-41d4-a716-446655440001","qty":5}]' \
  Idempotency-Key:550e8400-e29b-41d4-a716-446655440101

# Освободить резервацию
http DELETE http://localhost:8083/api/v1/reservations/550e8400-e29b-41d4-a716-446655440010
```

### cURL

```bash
# Увеличить остаток товара
curl -X POST http://localhost:8083/api/v1/stocks/adjust \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 550e8400-e29b-41d4-a716-446655440100" \
  -d '{
    "product_id": "550e8400-e29b-41d4-a716-446655440000",
    "delta": 10
  }'

# Создать резервацию
curl -X POST http://localhost:8083/api/v1/reservations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 550e8400-e29b-41d4-a716-446655440101" \
  -d '{
    "order_id": "550e8400-e29b-41d4-a716-446655440000",
    "items": [
      {"product_id": "550e8400-e29b-41d4-a716-446655440001", "qty": 5}
    ]
  }'

# Освободить резервацию
curl -X DELETE http://localhost:8083/api/v1/reservations/550e8400-e29b-41d4-a716-446655440010
```

## События Kafka

### Публикуемые события

**inventory.events:**

- `stock.adjusted` - остатки товара изменены
- `stock.reserved` - товар зарезервирован
- `stock.released` - резервация освобождена
- `stock.insufficient` - недостаточно товара на складе

### Подписка на события

Сервис подписывается на `orders.events` и обрабатывает:
- `order.created` - автоматически создает резервации для нового заказа

## Метрики

Доступны на `/metrics`:

- `inventory_adjust_stock_total` - общее количество корректировок остатков
- `inventory_adjust_stock_errors_total` - ошибки корректировок
- `inventory_adjust_stock_duration_seconds` - время выполнения корректировки
- `inventory_reservation_total` - общее количество резерваций
- `inventory_reservation_errors_total` - ошибки резерваций
- `inventory_reservation_duration_seconds` - время создания резервации
- `inventory_release_reservation_total` - общее количество освобождений
- `inventory_release_reservation_errors_total` - ошибки освобождения
- `inventory_release_reservation_duration_seconds` - время освобождения
- `inventory_stock_qty` - текущее количество товара на складе (по product_id)

## База данных

Схема: `inventory`

Таблицы:
- `stocks` - остатки товаров
- `reservations` - резервации
- `idempotency_keys` - ключи идемпотентности

Миграции: `infra/sql/inventory/`

## Health Check

```bash
curl http://localhost:8083/health
```

Ответ: `200 OK` с телом `OK`


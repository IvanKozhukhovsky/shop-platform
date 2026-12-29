# Inventory Service

Сервис управления остатками товаров и резервированием для e-commerce платформы.

## Функциональность

- Управление остатками товаров (увеличение/уменьшение)
- Резервирование товаров под заказы
- Освобождение резерваций
- Подписка на события `order.created`, `order.failed`, `order.cancelled` и в режиме v2 на `order.confirmed` из Kafka
- Публикация событий об остатках и резервах через transactional outbox
- Поддержка идемпотентности запросов через заголовок `Idempotency-Key`
- Метрики Prometheus для мониторинга

## API Endpoints

### POST /api/v1/stocks/adjust

Корректировка остатков товара. При повторе того же запроса с `Idempotency-Key` в течение 24 часов сервис возвращает сохранённый ответ. Повтор ключа с другим содержимым вернёт `409 Conflict`.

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

Создание ручного резерва. Поле `order_id` здесь служит внешним идентификатором ручной операции. При совпадении с идентификатором заказа из Orders сервис хранит два независимых решения и два набора резервов. Оба расходуют общие свободные остатки. Вызов HTTP не публикует `inventory.reserved` или `inventory.insufficient` и не инициирует оплату.

Сервис принимает одно решение по каждому идентификатору в пределах источника. Позиции одного товара суммируются. Если хотя бы одной позиции не хватает, остатки всех товаров сохраняются без изменений. После отказа для новой ручной попытки нужен новый идентификатор.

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
- `409 Conflict` - недостаточно товара или повтор ключа либо ручного идентификатора содержит другие данные

### DELETE /api/v1/reservations/{id}

Освобождение ручного резерва. Повторное освобождение того же резерва не меняет остатки. Резервы, созданные для Orders, освобождаются только при обработке событий `order.failed` или `order.cancelled`. Миграция 002 относит к Orders все ранее созданные резервы.

**Заголовки:**
- `X-Trace-Id` (опционально) - ID трассировки

**Ответ:** `204 No Content`

**Ошибки:**
- `404 Not Found` - ручной резерв не найден или указанный резерв принадлежит Orders

## Запуск

### Локально

```bash
# Переменные окружения (опционально)
export PORT=8083
export DATABASE_URL="postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=inventory"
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

- `inventory.adjusted` - остатки товара изменены
- `inventory.reserved` - товар зарезервирован для Orders
- `inventory.committed` - продажа зафиксирована по подтверждённому заказу v2
- `inventory.released` - резервы заказа освобождены
- `inventory.reservation_released` - освобождён отдельный ручной резерв
- `inventory.insufficient` - недостаточно товара для заказа из Orders

### Подписка на события

Сервис подписывается на `orders.events` и обрабатывает:
- `order.created` - автоматически создает резервации для нового заказа
- `order.confirmed` в v2 фиксирует продажу. Резерв и строки заказа переходят из `reserved` в `committed`. Свободное количество уже уменьшено при резервировании.
- `order.failed` возвращает только активный резерв. Отказ отдельной попытки оплаты не завершает заказ.
- `order.cancelled` возвращает зарезервированные или ранее проданные единицы ровно один раз.

Миграция `004_commit_reservations` добавляет два состояния для операций Orders. Если при восстановлении потока первым пришёл `order.confirmed`, сервис запоминает его в `awaiting_items`. Поздний `order.created` списывает позиции один раз и сразу фиксирует продажу. При нехватке остатков обработка такой оплаченной продажи ждёт восстановления данных склада. Отмена блокирует повторный резерв даже при поздних сообщениях. Ручные резервы и другие магазины изолированы по источнику, приложению и магазину.

Изменение остатков, ответ для ключа и событие записываются в одной транзакции PostgreSQL. Воркер публикует события в Kafka, сохраняя `event_id` при повторе. Получатели должны обрабатывать повторы идемпотентно.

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
- `reservation_orders` - решение о резерве по паре `order_id` и `source` (`manual` или `orders`)
- `outbox` - сохраняет события до подтверждения публикации в Kafka

Миграции: `infra/sql/inventory/`

## Health Check

```bash
curl http://localhost:8083/health
```

Ответ: `200 OK` с телом `OK`


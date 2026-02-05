# Catalog Service

Сервис для управления каталогом товаров. Предоставляет CRUD операции для продуктов и публикует события в Kafka.

## Запуск

### Локально

```bash
# Установите переменные окружения (опционально)
export PORT=8082
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/shop?sslmode=disable&search_path=catalog"
export KAFKA_BROKERS="localhost:9092"
export KAFKA_TOPIC="catalog.events"
export LOG_LEVEL="info"

# Запустите сервис
go run cmd/catalog-service/main.go
```

### Docker

```bash
docker build -t catalog-service -f deploy/docker/Dockerfile.catalog .
docker run -p 8082:8082 catalog-service
```

## API Endpoints

### POST /api/v1/products
Создать новый продукт

```bash
curl -X POST http://localhost:8082/api/v1/products \
  -H "Content-Type: application/json" \
  -d '{
    "sku": "PROD-001",
    "name": "Test Product",
    "price_cents": 1000,
    "enabled": true
  }'
```

### GET /api/v1/products
Список продуктов с пагинацией и фильтрами

```bash
curl "http://localhost:8082/api/v1/products?page=1&page_size=20&sort_by=name&sort_order=asc&enabled=true&search=test"
```

### GET /api/v1/products/{id}
Получить продукт по ID

```bash
curl http://localhost:8082/api/v1/products/{product-id}
```

### PUT /api/v1/products/{id}
Обновить продукт

```bash
curl -X PUT http://localhost:8082/api/v1/products/{product-id} \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Updated Product",
    "price_cents": 1500
  }'
```

### DELETE /api/v1/products/{id}
Удалить продукт

```bash
curl -X DELETE http://localhost:8082/api/v1/products/{product-id}
```

## События Kafka

Сервис публикует следующие события в топик `catalog.events`:

- `product.created` - при создании продукта
- `product.updated` - при обновлении продукта
- `product.deleted` - при удалении продукта

Формат события соответствует общему формату платформы с полями: `event_type`, `event_id`, `aggregate_id`, `occurred_at`, `data`, `trace_id`, `schema_version`.

## Метрики

Сервис экспортирует метрики Prometheus на `/metrics`:

- `catalog_requests_total` - общее количество запросов (с метками: method, endpoint, status)
- `db_query_duration_seconds` - длительность запросов к БД (с меткой: operation)

## Тестирование

```bash
# Запустить интеграционные тесты
go test ./internal/catalog/... -v

# Запустить с покрытием
go test ./internal/catalog/... -cover
```

## OpenAPI

Спецификация доступна в `docs/openapi/catalog-service.yaml`


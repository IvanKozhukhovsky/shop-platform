# Быстрый старт

Краткое руководство по началу работы с Shop Platform.

## 1. Запуск инфраструктуры

```bash
# Запуск всех сервисов инфраструктуры (PostgreSQL, Kafka, Prometheus, Grafana, Jaeger)
task infra:up
```

**Важно:** образ Postgres не применяет миграции автоматически. После первого запуска инфраструктуры **обязательно** выполните:

```bash
# Создание схем БД (один раз)
task infra:schemas:init

# Применение миграций по всем схемам
task migrate:up
```

Без этих шагов сервисы не смогут подключиться к БД.

## 2. Запуск сервисов

```bash
# Запуск всех сервисов в фоне (логи в logs/)
task all:run

# Или по одному сервису в текущем терминале:
task svc:gateway:run   # API Gateway (8080)
task svc:auth:run      # Auth (8081)
task svc:catalog:run   # Catalog (8082)
task svc:inventory:run  # Inventory (8083)
task svc:orders:run    # Orders (8084)
task svc:payments:run  # Payments (8085)
task svc:notify:run    # Notification (8086)
task svc:reporting:run # Reporting (8087)
```

Остановка всех фоновых сервисов: `task all:stop`.

## 3. Проверка работоспособности

```bash
# Проверка health endpoints
curl http://localhost:8080/health  # API Gateway
curl http://localhost:8081/health  # Auth Service
curl http://localhost:8082/health  # Catalog Service
# и т.д.
```

## 4. Первые шаги

### Регистрация и вход

```bash
# Регистрация
curl -X POST http://localhost:8080/auth/register \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }'

# Вход и получение токена
TOKEN=$(curl -s -X POST http://localhost:8080/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }' | jq -r '.access_token')

echo "Token: $TOKEN"
```

### Создание товара

```bash
curl -X POST http://localhost:8080/api/v1/products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sku": "PROD-001",
    "name": "Ноутбук",
    "price_cents": 99900,
    "enabled": true
  }'
```

### Пополнение склада

```bash
# Сохраните PRODUCT_ID из предыдущего шага
PRODUCT_ID="550e8400-e29b-41d4-a716-446655440000"

curl -X POST http://localhost:8080/api/v1/stocks/adjust \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: stock-$(date +%s)" \
  -d "{
    \"product_id\": \"$PRODUCT_ID\",
    \"delta\": 100
  }"
```

### Создание заказа

```bash
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{
    \"items\": [
      {
        \"product_id\": \"$PRODUCT_ID\",
        \"qty\": 1
      }
    ]
  }"
```

## 5. Автоматическое тестирование

```bash
# Запуск скрипта тестирования
./scripts/test-api.sh
```

## 6. Мониторинг

- **Grafana**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9090
- **Jaeger**: http://localhost:16686

## 7. Остановка

```bash
# Остановка всех сервисов
task all:stop

# Остановка инфраструктуры
task infra:down
```

## Полная документация

См. [API_USAGE_GUIDE.md](./API_USAGE_GUIDE.md) для полного руководства по API.


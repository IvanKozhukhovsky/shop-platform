# Быстрый старт

Краткое руководство по началу работы с Shop Platform.

## 1. Запуск инфраструктуры

```bash
# Запуск всех сервисов инфраструктуры (PostgreSQL, Kafka, Prometheus, Grafana, Jaeger)
task infra:up

# Инициализация схем БД
task infra:schemas:init

# Применение миграций
task migrate:up:all
```

## 2. Запуск сервисов

```bash
# Запуск всех сервисов
task all:run

# Или по отдельности
task run:api-gateway
task run:auth-service
task run:catalog-service
# и т.д.
```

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


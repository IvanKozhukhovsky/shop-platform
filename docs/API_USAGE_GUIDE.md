# Руководство по использованию Shop Platform API

Полное руководство по работе с API платформы интернет-магазина.

## Содержание

1. [Быстрый старт](#быстрый-старт)
2. [Аутентификация](#аутентификация)
3. [Каталог товаров](#каталог-товаров)
4. [Управление инвентарем](#управление-инвентарем)
5. [Заказы](#заказы)
6. [Платежи](#платежи)
7. [Отчеты](#отчеты)
8. [Утилиты](#утилиты)

---

## Быстрый старт

### Базовый URL

Все запросы идут через API Gateway:
```
http://localhost:8080
```

### Формат запросов

- **Content-Type**: `application/json`
- **Authorization**: `Bearer <JWT_TOKEN>` (для защищенных endpoints)

### Получение токена

```bash
# 1. Регистрация пользователя
curl -X POST http://localhost:8080/auth/register \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }'

# 2. Вход и получение токена
TOKEN=$(curl -s -X POST http://localhost:8080/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }' | jq -r '.access_token')

echo "Token: $TOKEN"
```

---

## Аутентификация

### POST /auth/register

Регистрация нового пользователя.

**Запрос:**
```bash
curl -X POST http://localhost:8080/auth/register \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }'
```

**Ответ (201 Created):**
```json
{
  "user_id": "550e8400-e29b-41d4-a716-446655440000",
  "email": "user@example.com"
}
```

**Ошибки:**
- `400` - Email и пароль обязательны, пароль минимум 8 символов
- `400` - Пользователь уже существует

---

### POST /auth/login

Вход в систему и получение JWT токена.

**Запрос:**
```bash
curl -X POST http://localhost:8080/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }'
```

**Ответ (200 OK):**
```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "expires_in": 3600
}
```

**Ошибки:**
- `401` - Неверные учетные данные

---

### POST /auth/refresh

Обновление access token с помощью refresh token.

**Запрос:**
```bash
curl -X POST http://localhost:8080/auth/refresh \
  -H "Content-Type: application/json" \
  -d '{
    "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
  }'
```

**Ответ (200 OK):**
```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "expires_in": 3600
}
```

---

### GET /auth/me

Получение информации о текущем пользователе.

**Запрос:**
```bash
curl -X GET http://localhost:8080/auth/me \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (200 OK):**
```json
{
  "user_id": "550e8400-e29b-41d4-a716-446655440000",
  "email": "user@example.com"
}
```

---

## Каталог товаров

Все endpoints требуют JWT токен.

### POST /api/v1/products

Создание нового товара.

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sku": "PROD-001",
    "name": "Ноутбук Dell XPS 13",
    "price_cents": 99900,
    "enabled": true
  }'
```

**Ответ (201 Created):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "sku": "PROD-001",
  "name": "Ноутбук Dell XPS 13",
  "price_cents": 99900,
  "enabled": true,
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:00:00Z"
}
```

**Параметры:**
- `sku` (string, обязательный) - Уникальный артикул товара
- `name` (string, обязательный) - Название товара
- `price_cents` (int, обязательный) - Цена в центах (неотрицательное число)
- `enabled` (bool, опциональный) - Доступен ли товар для продажи (по умолчанию `true`)

**Ошибки:**
- `400` - Неверный формат запроса
- `409` - Товар с таким SKU уже существует

---

### GET /api/v1/products

Получение списка товаров с пагинацией и фильтрацией.

**Запрос:**
```bash
# Базовый запрос
curl -X GET "http://localhost:8080/api/v1/products" \
  -H "Authorization: Bearer $TOKEN"

# С параметрами
curl -X GET "http://localhost:8080/api/v1/products?page=1&page_size=10&enabled=true&sort_by=name&sort_order=asc&search=laptop" \
  -H "Authorization: Bearer $TOKEN"
```

**Параметры запроса:**
- `page` (int, по умолчанию 1) - Номер страницы
- `page_size` (int, по умолчанию 20) - Размер страницы
- `enabled` (bool, опциональный) - Фильтр по доступности
- `sort_by` (string, опциональный) - Сортировка: `name`, `price`, `created_at`
- `sort_order` (string, опциональный) - Порядок: `asc`, `desc`
- `search` (string, опциональный) - Поиск по названию или SKU

**Ответ (200 OK):**
```json
{
  "products": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "sku": "PROD-001",
      "name": "Ноутбук Dell XPS 13",
      "price_cents": 99900,
      "enabled": true,
      "created_at": "2024-11-06T12:00:00Z",
      "updated_at": "2024-11-06T12:00:00Z"
    }
  ],
  "total": 1,
  "page": 1,
  "page_size": 20
}
```

---

### GET /api/v1/products/{id}

Получение товара по ID.

**Запрос:**
```bash
PRODUCT_ID="550e8400-e29b-41d4-a716-446655440000"
curl -X GET "http://localhost:8080/api/v1/products/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (200 OK):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "sku": "PROD-001",
  "name": "Ноутбук Dell XPS 13",
  "price_cents": 99900,
  "enabled": true,
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:00:00Z"
}
```

**Ошибки:**
- `404` - Товар не найден

---

### PUT /api/v1/products/{id}

Обновление товара.

**Запрос:**
```bash
PRODUCT_ID="550e8400-e29b-41d4-a716-446655440000"
curl -X PUT "http://localhost:8080/api/v1/products/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Ноутбук Dell XPS 13 (обновлено)",
    "price_cents": 89900,
    "enabled": false
  }'
```

**Параметры (все опциональные):**
- `name` (string) - Новое название
- `price_cents` (int) - Новая цена (неотрицательное число)
- `enabled` (bool) - Доступность товара

**Ответ (200 OK):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "sku": "PROD-001",
  "name": "Ноутбук Dell XPS 13 (обновлено)",
  "price_cents": 89900,
  "enabled": false,
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:05:00Z"
}
```

---

### DELETE /api/v1/products/{id}

Удаление товара.

**Запрос:**
```bash
PRODUCT_ID="550e8400-e29b-41d4-a716-446655440000"
curl -X DELETE "http://localhost:8080/api/v1/products/$PRODUCT_ID" \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (204 No Content)**

**Ошибки:**
- `404` - Товар не найден

---

## Управление инвентарем

Все endpoints требуют JWT токен.

### POST /api/v1/stocks/adjust

Пополнение или списание товара со склада.

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/stocks/adjust \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-123" \
  -d '{
    "product_id": "550e8400-e29b-41d4-a716-446655440000",
    "delta": 100
  }'
```

**Параметры:**
- `product_id` (UUID, обязательный) - ID товара
- `delta` (int, обязательный) - Изменение количества:
  - Положительное число = пополнение
  - Отрицательное число = списание
  - Остаток не может быть отрицательным

**Заголовки:**
- `Idempotency-Key` (опциональный) - Ключ идемпотентности для предотвращения дублирования операций

**Ответ (200 OK):**
```json
{
  "product_id": "550e8400-e29b-41d4-a716-446655440000",
  "qty": 100
}
```

**Примеры:**

```bash
# Пополнение на 50 единиц
curl -X POST http://localhost:8080/api/v1/stocks/adjust \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"product_id": "550e8400-e29b-41d4-a716-446655440000", "delta": 50}'

# Списание 10 единиц
curl -X POST http://localhost:8080/api/v1/stocks/adjust \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"product_id": "550e8400-e29b-41d4-a716-446655440000", "delta": -10}'
```

**Ошибки:**
- `400` - Неверный формат запроса
- `400` - Неверное количество (delta = 0 или приведет к отрицательному остатку)

---

### POST /api/v1/reservations

Создание резервации товара для заказа.

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/reservations \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-456" \
  -d '{
    "order_id": "660e8400-e29b-41d4-a716-446655440001",
    "items": [
      {
        "product_id": "550e8400-e29b-41d4-a716-446655440000",
        "qty": 2
      }
    ]
  }'
```

**Параметры:**
- `order_id` (UUID, обязательный) - ID заказа
- `items` (array, обязательный) - Список товаров для резервации:
  - `product_id` (UUID) - ID товара
  - `qty` (int) - Количество

**Ответ (201 Created):**
```json
[
  {
    "id": "770e8400-e29b-41d4-a716-446655440002",
    "order_id": "660e8400-e29b-41d4-a716-446655440001",
    "product_id": "550e8400-e29b-41d4-a716-446655440000",
    "qty": 2,
    "status": "reserved",
    "created_at": "2024-11-06T12:00:00Z",
    "updated_at": "2024-11-06T12:00:00Z"
  }
]
```

**Ошибки:**
- `400` - Неверный формат запроса
- `409` - Недостаточно товара на складе

---

### DELETE /api/v1/reservations/{id}

Освобождение резервации (возврат товара на склад).

**Запрос:**
```bash
RESERVATION_ID="770e8400-e29b-41d4-a716-446655440002"
curl -X DELETE "http://localhost:8080/api/v1/reservations/$RESERVATION_ID" \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (204 No Content)**

**Ошибки:**
- `404` - Резервация не найдена

---

## Заказы

Все endpoints требуют JWT токен.

### POST /api/v1/orders

Создание нового заказа.

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "items": [
      {
        "product_id": "550e8400-e29b-41d4-a716-446655440000",
        "qty": 1
      }
    ]
  }'
```

**Параметры:**
- `items` (array, обязательный) - Список товаров:
  - `product_id` (UUID) - ID товара
  - `qty` (int) - Количество

**Ответ (201 Created):**
```json
{
  "id": "660e8400-e29b-41d4-a716-446655440001",
  "user_id": "880e8400-e29b-41d4-a716-446655440003",
  "status": "pending",
  "total_cents": 99900,
  "items": [
    {
      "product_id": "550e8400-e29b-41d4-a716-446655440000",
      "qty": 1,
      "price_cents": 99900
    }
  ],
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:00:00Z"
}
```

**Примечание:** При создании заказа автоматически:
1. Проверяется наличие товара в каталоге
2. Рассчитывается итоговая сумма
3. Создается событие `order.created` в Kafka
4. Inventory service резервирует товар
5. Payment service авторизует платеж

**Ошибки:**
- `400` - Заказ должен содержать хотя бы один товар
- `500` - Ошибка при создании заказа

---

### GET /api/v1/orders/{id}

Получение заказа по ID.

**Запрос:**
```bash
ORDER_ID="660e8400-e29b-41d4-a716-446655440001"
curl -X GET "http://localhost:8080/api/v1/orders/$ORDER_ID" \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (200 OK):**
```json
{
  "id": "660e8400-e29b-41d4-a716-446655440001",
  "user_id": "880e8400-e29b-41d4-a716-446655440003",
  "status": "confirmed",
  "total_cents": 99900,
  "items": [
    {
      "product_id": "550e8400-e29b-41d4-a716-446655440000",
      "qty": 1,
      "price_cents": 99900
    }
  ],
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:05:00Z"
}
```

**Статусы заказа:**
- `pending` - Ожидает обработки
- `confirmed` - Подтвержден
- `cancelled` - Отменен
- `failed` - Ошибка при обработке

**Ошибки:**
- `404` - Заказ не найден

---

### POST /api/v1/orders/{id}/cancel

Отмена заказа.

**Запрос:**
```bash
ORDER_ID="660e8400-e29b-41d4-a716-446655440001"
curl -X POST "http://localhost:8080/api/v1/orders/$ORDER_ID/cancel" \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (204 No Content)**

**Ошибки:**
- `404` - Заказ не найден

---

## Платежи

Все endpoints требуют JWT токен.

### POST /api/v1/payments/authorize

Авторизация платежа (резервирование средств).

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/payments/authorize \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-789" \
  -d '{
    "order_id": "660e8400-e29b-41d4-a716-446655440001",
    "amount_cents": 99900
  }'
```

**Параметры:**
- `order_id` (UUID, обязательный) - ID заказа
- `amount_cents` (int, обязательный) - Сумма в центах (должна быть > 0)

**Ответ (200 OK):**
```json
{
  "payment_id": "990e8400-e29b-41d4-a716-446655440004",
  "order_id": "660e8400-e29b-41d4-a716-446655440001",
  "amount_cents": 99900,
  "status": "authorized",
  "created_at": "2024-11-06T12:00:00Z"
}
```

**Ошибки:**
- `400` - Неверный формат запроса
- `402` - Ошибка авторизации платежа (PSP отклонил)
- `404` - Платеж не найден

---

### POST /api/v1/payments/capture

Захват платежа (списание средств).

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/payments/capture \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-101" \
  -d '{
    "payment_id": "990e8400-e29b-41d4-a716-446655440004"
  }'
```

**Параметры:**
- `payment_id` (UUID, обязательный) - ID платежа

**Ответ (200 OK):**
```json
{
  "payment_id": "990e8400-e29b-41d4-a716-446655440004",
  "order_id": "660e8400-e29b-41d4-a716-446655440001",
  "amount_cents": 99900,
  "status": "captured",
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:05:00Z"
}
```

**Ошибки:**
- `400` - Платеж должен быть авторизован для захвата
- `402` - Ошибка захвата платежа (PSP отклонил)
- `404` - Платеж не найден

---

### POST /api/v1/payments/refund

Возврат платежа.

**Запрос:**
```bash
curl -X POST http://localhost:8080/api/v1/payments/refund \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-102" \
  -d '{
    "payment_id": "990e8400-e29b-41d4-a716-446655440004"
  }'
```

**Параметры:**
- `payment_id` (UUID, обязательный) - ID платежа

**Ответ (200 OK):**
```json
{
  "payment_id": "990e8400-e29b-41d4-a716-446655440004",
  "order_id": "660e8400-e29b-41d4-a716-446655440001",
  "amount_cents": 99900,
  "status": "refunded",
  "created_at": "2024-11-06T12:00:00Z",
  "updated_at": "2024-11-06T12:10:00Z"
}
```

**Ошибки:**
- `400` - Платеж должен быть захвачен для возврата
- `402` - Ошибка возврата платежа (PSP отклонил)
- `404` - Платеж не найден

**Статусы платежа:**
- `authorized` - Авторизован (средства зарезервированы)
- `captured` - Захвачен (средства списаны)
- `refunded` - Возвращен

---

## Отчеты

Все endpoints требуют JWT токен.

### GET /api/v1/reports/sales

Отчет по продажам за период.

**Запрос:**
```bash
curl -X GET "http://localhost:8080/api/v1/reports/sales?from=2024-11-01&to=2024-11-30" \
  -H "Authorization: Bearer $TOKEN"
```

**Параметры запроса:**
- `from` (string, обязательный) - Начальная дата в формате `YYYY-MM-DD`
- `to` (string, обязательный) - Конечная дата в формате `YYYY-MM-DD`
- Период не может превышать 365 дней

**Ответ (200 OK):**
```json
{
  "from": "2024-11-01T00:00:00Z",
  "to": "2024-11-30T23:59:59Z",
  "total_orders": 150,
  "total_revenue_cents": 14985000,
  "average_order_value_cents": 99900
}
```

**Ошибки:**
- `400` - Неверный формат даты или период превышает 365 дней

---

### GET /api/v1/reports/orders/by-status

Отчет по заказам по статусам.

**Запрос:**
```bash
curl -X GET "http://localhost:8080/api/v1/reports/orders/by-status" \
  -H "Authorization: Bearer $TOKEN"
```

**Ответ (200 OK):**
```json
{
  "pending": 10,
  "confirmed": 120,
  "cancelled": 15,
  "failed": 5
}
```

---

## Утилиты

### Полный пример: создание заказа от начала до конца

```bash
# 1. Регистрация и получение токена
TOKEN=$(curl -s -X POST http://localhost:8080/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }' | jq -r '.access_token')

# 2. Создание товара
PRODUCT_RESPONSE=$(curl -s -X POST http://localhost:8080/api/v1/products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sku": "LAPTOP-001",
    "name": "Ноутбук",
    "price_cents": 99900,
    "enabled": true
  }')

PRODUCT_ID=$(echo $PRODUCT_RESPONSE | jq -r '.id')
echo "Создан товар: $PRODUCT_ID"

# 3. Пополнение склада
curl -X POST http://localhost:8080/api/v1/stocks/adjust \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: stock-$(date +%s)" \
  -d "{
    \"product_id\": \"$PRODUCT_ID\",
    \"delta\": 100
  }"

# 4. Создание заказа
ORDER_RESPONSE=$(curl -s -X POST http://localhost:8080/api/v1/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{
    \"items\": [
      {
        \"product_id\": \"$PRODUCT_ID\",
        \"qty\": 1
      }
    ]
  }")

ORDER_ID=$(echo $ORDER_RESPONSE | jq -r '.id')
echo "Создан заказ: $ORDER_ID"

# 5. Проверка статуса заказа
sleep 5
curl -s -X GET "http://localhost:8080/api/v1/orders/$ORDER_ID" \
  -H "Authorization: Bearer $TOKEN" | jq '.status'
```

---

### Очистка данных (для тестирования)

**Внимание:** Эти команды удаляют данные напрямую из БД. Используйте только для разработки!

```bash
# Подключение к БД
PGPASSWORD=postgres psql -h localhost -p 5433 -U postgres -d shop

# Очистка всех таблиц (в psql)
TRUNCATE TABLE orders.order_items, orders.orders, orders.outbox CASCADE;
TRUNCATE TABLE payments.payments CASCADE;
TRUNCATE TABLE inventory.reservations, inventory.stocks CASCADE;
TRUNCATE TABLE catalog.products, catalog.outbox CASCADE;
TRUNCATE TABLE notifications.notifications CASCADE;
TRUNCATE TABLE reporting.sales_events CASCADE;
```

---

### Скрипт для быстрого тестирования

Создайте файл `test-api.sh`:

```bash
#!/bin/bash

BASE_URL="http://localhost:8080"

# Получение токена
echo "1. Получение токена..."
TOKEN=$(curl -s -X POST "$BASE_URL/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"email": "user@example.com", "password": "password123"}' \
  | jq -r '.access_token')

if [ "$TOKEN" == "null" ] || [ -z "$TOKEN" ]; then
  echo "Ошибка: не удалось получить токен"
  exit 1
fi

echo "✓ Токен получен"

# Создание товара
echo "2. Создание товара..."
PRODUCT=$(curl -s -X POST "$BASE_URL/api/v1/products" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sku": "TEST-001",
    "name": "Тестовый товар",
    "price_cents": 10000,
    "enabled": true
  }')

PRODUCT_ID=$(echo $PRODUCT | jq -r '.id')
echo "✓ Товар создан: $PRODUCT_ID"

# Пополнение склада
echo "3. Пополнение склада..."
curl -s -X POST "$BASE_URL/api/v1/stocks/adjust" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: test-$(date +%s)" \
  -d "{\"product_id\": \"$PRODUCT_ID\", \"delta\": 50}" > /dev/null
echo "✓ Склад пополнен"

# Создание заказа
echo "4. Создание заказа..."
ORDER=$(curl -s -X POST "$BASE_URL/api/v1/orders" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"items\": [{\"product_id\": \"$PRODUCT_ID\", \"qty\": 1}]}")

ORDER_ID=$(echo $ORDER | jq -r '.id')
echo "✓ Заказ создан: $ORDER_ID"

# Проверка статуса
echo "5. Проверка статуса заказа..."
sleep 3
STATUS=$(curl -s -X GET "$BASE_URL/api/v1/orders/$ORDER_ID" \
  -H "Authorization: Bearer $TOKEN" | jq -r '.status')
echo "✓ Статус заказа: $STATUS"

echo ""
echo "Готово! Заказ $ORDER_ID имеет статус $STATUS"
```

Запуск:
```bash
chmod +x test-api.sh
./test-api.sh
```

---

## Коды ошибок

- `400 Bad Request` - Неверный формат запроса
- `401 Unauthorized` - Требуется аутентификация
- `402 Payment Required` - Ошибка платежа (PSP отклонил)
- `404 Not Found` - Ресурс не найден
- `409 Conflict` - Конфликт (например, товар с таким SKU уже существует)
- `500 Internal Server Error` - Внутренняя ошибка сервера

---

## Дополнительные заголовки

- `Idempotency-Key` - Ключ идемпотентности для предотвращения дублирования операций (для payments и inventory)
- `X-Trace-Id` - ID трейса для отслеживания запроса (опционально)

---

## Мониторинг

- **Prometheus метрики**: http://localhost:9090
- **Grafana дашборды**: http://localhost:3000
- **Jaeger трейсы**: http://localhost:16686

---

## Поддержка

При возникновении проблем проверьте:
1. Логи сервисов: `docker logs <service-name>`
2. Метрики в Prometheus
3. Трейсы в Jaeger
4. Статус сервисов: `curl http://localhost:8080/health`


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

Примеры используют Gateway по адресу `http://localhost:8080`. Перед запуском выполните `task secrets:init` и [подготовьте инфраструктуру и миграции](QUICK_START.md). Переменные `ORDERS_SERVICE_TOKEN` и `PAYMENTS_SERVICE_TOKEN` остаются на сервере.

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
  }' | jq -er '.access_token')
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
  "email": "user@example.com",
  "role": "user"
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
  "email": "user@example.com",
  "role": "user"
}
```

---

## Каталог товаров

Для всех запросов нужен JWT.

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
- `price_cents` (int, обязательный) - Цена в минимальных единицах валюты каталога (неотрицательное число)
- `enabled` (bool, опциональный) - Доступен ли товар для продажи (по умолчанию `false`)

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

Для всех запросов нужен JWT.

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
- `409` - Повтор ключа с другим запросом. Один ключ действует 24 часа.

---

### POST /api/v1/reservations

При обычной покупке Inventory создаёт резерв по событию `order.created`. Этот метод позволяет отдельно проверить резервирование. Для одного заказа сохранится одно решение по всем позициям.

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
- `409` - Недостаточно товара, заказ отменён или содержимое повторного запроса отличается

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

Запросы идут через Gateway с `Authorization: Bearer <JWT>`. Заказ может читать и отменять только его владелец. Gateway определяет пользователя по JWT и сам передаёт служебные заголовки.

### POST /api/v1/orders

Создайте товар и пополните склад по [примеру](QUICK_START.md). В `PRODUCT_ID` сохраните UUID товара. В этом запросе `pm_checkout` служит примером для эмулятора. При оплате через Stripe замените его идентификатором PaymentMethod, полученным в клиентском приложении.

```bash
PAYMENT_METHOD=pm_checkout
CHECKOUT_KEY=$(openssl rand -hex 16)
ORDER_ID=$(curl -fsS http://localhost:8080/api/v1/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: $CHECKOUT_KEY" \
  -H "Content-Type: application/json" \
  -d "$(jq -nc --arg id "$PRODUCT_ID" --arg pm "$PAYMENT_METHOD" \
    '{items:[{product_id:$id,qty:1}],currency:"USD",payment_method:$pm}')" \
  | jq -er '.id')
```

- `items` содержит хотя бы одну позицию. Передайте каждый UUID товара один раз с положительным целым `qty`.
- Orders получает цены из каталога и рассчитывает положительную сумму `total_cents`. Не передавайте сумму, владельца или статус заказа.
- `currency` можно опустить. Если поле передано, оно должно совпадать с `ORDERS_CURRENCY`, по умолчанию `USD`. Пересчёта валют нет.
- `payment_method` можно опустить при использовании `mock`. Для Stripe нужен токен `pm_…`. Номер карты и CVC в эти запросы не включайте.

Пример ответа `201 Created` для товара стоимостью 12,50 USD.

```json
{
  "id": "660e8400-e29b-41d4-a716-446655440001",
  "user_id": "880e8400-e29b-41d4-a716-446655440003",
  "status": "pending",
  "total_cents": 1250,
  "currency": "USD",
  "cancellation_pending": false,
  "items": [
    {"product_id": "550e8400-e29b-41d4-a716-446655440000", "qty": 1, "price_cents": 1250}
  ],
  "created_at": "2026-01-15T10:00:00Z",
  "updated_at": "2026-01-15T10:00:00Z"
}
```

`201` подтверждает создание заказа. Резерв, авторизация и списание выполняются асинхронно. `400` означает некорректное тело, список позиций, валюту или формат токена.

Для повтора после тайм-аута сохраните `CHECKOUT_KEY` и отправьте тот же запрос с тем же заголовком `Idempotency-Key` (до 255 байт). Для этого покупателя Orders вернёт уже созданный заказ. Изменение состава корзины, валюты или способа оплаты при том же ключе вернёт `409`. Для новой покупки создайте новый ключ. Без заголовка каждый POST создаёт новый заказ. Ключи внутренних платёжных команд формирует сам Orders.

### GET /api/v1/orders/{id}

```bash
curl -fsS "http://localhost:8080/api/v1/orders/$ORDER_ID" \
  -H "Authorization: Bearer $TOKEN" \
  | jq '{id,status,total_cents,currency,payment_status,latest_payment_id,cancellation_pending}'
```

При `200` проверьте `status`. Для отсутствующего или чужого заказа сервис возвращает `404`.

| Статус заказа | Что означает |
| --- | --- |
| `pending` | Ожидается резерв, оплата или действие покупателя. |
| `confirmed` | Заказ оплачен. |
| `failed` | Резерв или оплата завершились отказом. |
| `cancelled` | Отмена завершена, при необходимости авторизация снята или деньги возвращены. |

После начала оплаты доступны `latest_payment_id` и `payment_status`. Для незавершённой отмены дополнительно выставляется `cancellation_pending=true`. Пока он установлен, прежний статус заказа сохраняется.

### POST /api/v1/orders/{id}/cancel

```bash
curl -i -X POST "http://localhost:8080/api/v1/orders/$ORDER_ID/cancel" \
  -H "Authorization: Bearer $TOKEN"
```

До начала оплаты заказ отменяется сразу. Для авторизованного платежа Orders снимает авторизацию, после списания запрашивает полный возврат. Если списание опередило отмену, Orders также запрашивает возврат.

| Ответ | Действие клиента |
| --- | --- |
| `204` | Отмена завершена. Повторная отмена того же отменённого заказа также возвращает `204`. |
| `202` | Запрос принят. Дождитесь результата через GET заказа. |
| `404` | Заказ не найден или принадлежит другому пользователю. |
| `409` | Отмена отклонена. Проверьте текущее состояние заказа. |
| `503` | Результат операции неизвестен. Orders сохраняет команду для повтора. Проверьте тот же заказ позже. |

## Платежи

Оформляйте оплату и возврат через Orders. Прямые команды `authorize`, `capture`, `void` и `refund` закрыты на Gateway, в том числе под префиксом `/payments`. Единственный входящий маршрут Payments на Gateway — `POST /api/v1/payments/webhooks/stripe`. Он предназначен для подписанных сообщений Stripe.

| `payment_status` заказа | Значение |
| --- | --- |
| `pending`, `processing` | Начата авторизация или ожидается ответ провайдера. |
| `requires_action` | Требуется подтверждение покупателя. |
| `authorized`, `capturing` | Средства зарезервированы или сервис ожидает итог списания. |
| `captured` | Средства списаны. |
| `void_pending`, `refund_pending` | Ожидается снятие авторизации или возврат. |
| `voided`, `refunded` | Авторизация снята или деньги возвращены. |
| `failed` | Оплата отклонена. |

При `requires_action` GET заказа может вернуть владельцу `client_secret` или `next_action_url`. Пример выше скрывает эти поля из вывода. Используйте их в клиентской интеграции для подтверждения платежа. После возврата покупателя снова запросите заказ. Признак успешной оплаты — `status=confirmed`. Не сохраняйте токены и секреты в журналах.

Настройка адаптеров, повторов и [внутренний API Payments](../cmd/payments-service/README.md) описаны отдельно.

## Отчеты

Оба запроса требуют JWT. Необязательный параметр `currency` выбирает одну валюту, по умолчанию `ORDERS_CURRENCY` или USD. Отчёты обновляются после доставки событий через Kafka.

### GET /api/v1/reports/sales

```bash
curl -fsS "http://localhost:8080/api/v1/reports/sales?from=2026-01-15&to=2026-01-15&currency=USD" \
  -H "Authorization: Bearer $TOKEN"
```

`from` и `to` обязательны, формат `YYYY-MM-DD`. Даты включены в диапазон, разница между ними не должна превышать 365 дней. Продажа учитывается по дате подтверждения в UTC. Отмена уменьшает выручку за исходную дату продажи.

```json
{
  "currency": "USD",
  "from": "2026-01-15T00:00:00Z",
  "to": "2026-01-15T00:00:00Z",
  "daily_sales": [
    {"date": "2026-01-15T00:00:00Z", "amount_cents": 1250, "order_count": 1}
  ],
  "total_amount_cents": 1250,
  "total_orders": 1
}
```

### GET /api/v1/reports/orders/by-status

```bash
curl -fsS "http://localhost:8080/api/v1/reports/orders/by-status?currency=USD" \
  -H "Authorization: Bearer $TOKEN"
```

Поле `currency` содержит валюту отчёта. Каждый элемент массива `orders_by_status` содержит `status`, `count`, `total_amount_cents` и `updated_at`. При неверной валюте или диапазоне дат отчёт вернёт `400`.

## Утилиты

- [Полный пример](QUICK_START.md) включает регистрацию, создание товара, пополнение склада, оплату и отмену заказа.
- `./scripts/test-api.sh` проверяет создание товара и заказа в локальном режиме `mock`. Для проверки итогового статуса используйте GET заказа.
- `task test:integration` запускает интеграционные тесты. Для временной PostgreSQL нужен Docker.

## Коды ошибок

- `400 Bad Request` — проверьте тело и параметры запроса.
- `401 Unauthorized` — нужен действующий JWT. Если у пользователя доступен каталог, а все заказы возвращают `401`, проверьте совпадение `ORDERS_SERVICE_TOKEN` в Gateway и Orders.
- `404 Not Found` — нет ресурса или доступа к заказу.
- `409 Conflict` — конфликт состояния, ключа или уникального идентификатора.
- `429 Too Many Requests` — превышен лимит запросов Gateway.
- `500 Internal Server Error`, `502 Bad Gateway`, `503 Service Unavailable` — проверьте готовность сервисов и их зависимости.

## Диагностика

В локальном запуске `task all:logs` показывает журналы сервисов. `GET /health` проверяет процесс, а `GET /ready` на Orders и Payments также проверяет доступ к PostgreSQL и Kafka. Если заказ остаётся в `pending`, проверьте `payment_status`, состояние провайдера и [очередь необработанных событий](EVENT_CONTRACTS.md#повторная-доставка-и-dlq).

[Prometheus](http://localhost:9090) · [Grafana](http://localhost:3000) · [Jaeger](http://localhost:16686)

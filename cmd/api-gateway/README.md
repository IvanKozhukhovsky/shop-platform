# API Gateway

Единая точка входа для всех микросервисов платформы.

## Функциональность

- **JWT-валидация**: Проверка токенов доступа для защищенных маршрутов
- **Rate Limiting**: Ограничение частоты запросов (по умолчанию 100 RPS, burst 200)
- **Маршрутизация**: Проксирование запросов к соответствующим сервисам по префиксам
- **Tracing**: Автоматическая генерация и проброс `X-Request-ID` и `trace_id`

## Маршруты

### Публичные маршруты без JWT
- `/auth/*` → auth-service (8081)
- `POST /api/v1/payments/webhooks/stripe` в v1 и `POST /api/v2/payments/webhooks/stripe/{connection_id}` в v2 → payments-service (8085). Подпись проверяется по исходному телу запроса с ключом [соответствующего подключения](../../docs/PAYMENT_CONNECTIONS.md).

### Защищённые маршруты с JWT
- `/catalog/*`, `/api/v1/products/*` → catalog-service (8082)
- `/inventory/*`, `/api/v1/stocks/*`, `/api/v1/reservations/*` → inventory-service (8083)
- В режиме v1 адреса `/orders/*` и `/api/v1/orders/*` ведут в orders-service (8084).
- `/notifications/*`, `/api/v1/notifications/*` → notification-service (8086)
- `/reports/*`, `/api/v1/reports/*` → reporting-service (8087)

Покупатель инициирует оплату и отменяет заказ через Orders. В режиме v1 Gateway передаёт идентификатор из проверенного JWT и свой `X-Service-Token`. Прямые команды оплаты через Gateway закрыты в обоих режимах.

### Заказы v2

Включите [политики витрины и сотрудников](../../docs/STORES_V2.md) для доступа к каталогу, складу и отчётам. При переходе на v2 прежние маршруты управления магазином и их псевдонимы отключаются.

Задайте `GATEWAY_ORDERS_ACCESS_FILE` с путём к файлу разрешений из хранилища секретов. Gateway читает его при запуске. Если файл отсутствует, повреждён или у записи нет списка пользователей, запуск прерывается. Если переменная не задана, действует v1. Для production укажите HTTPS-адрес `ORDERS_SERVICE_URL`.

В режиме v2 маршруты заказов v1 и псевдоним `/orders/*` отключены. К префиксу `/api/v2/applications/{application_id}/shops/{shop_id}` добавьте путь из таблицы.

| Метод и путь | Права |
| --- | --- |
| `POST /orders/payment-methods` | `orders.create`, с `order_id` также `orders.read` |
| `POST /orders` | `orders.create` |
| `POST /orders/{id}/payment-attempts` | `orders.read` и `orders.create` |
| `GET /orders/{id}` | `orders.read` |
| `POST /orders/{id}/cancel` | `orders.read` и `orders.cancel` |

Перед оформлением отправьте в `POST /orders/payment-methods` корзину `items` с полями `product_id` и `qty`. Можно указать валюту `currency`. Orders рассчитывает сумму по каталогу магазина. Gateway сверяет магазин и возвращает сумму в минимальных денежных единицах `amount_minor`, валюту и список `methods`.

Для `POST /orders` добавьте к корзине выбранный `method_id`, подтверждённую сумму `expected_amount_minor` и токен `instrument_token`, если у способа есть признак `instrument_required`. Поле `payment_method` сохранено для совместимости со старым карточным сценарием. При повторе оформления сохраняйте исходный `Idempotency-Key`. Действие покупателя `next_action` и актуальный статус запрашивайте через GET владельца. См. [пример витрины](../../examples/store-checkout/README.md).

До `reservation_expires_at` при `can_retry: true` запросите способы для уже созданного заказа через `POST /orders/payment-methods` с единственным полем `order_id`. Затем отправьте в `POST /orders/{id}/payment-attempts` выбранный `method_id` и при необходимости `instrument_token`. Для каждой новой попытки обязателен отдельный `Idempotency-Key`. При потере ответа повторите запрос с тем же ключом и телом. Gateway проверяет владельца перед запросом и сверяет идентификаторы в ответе. Успешный ответ 200 содержит текущий заказ. Оплату подтверждает его состояние.

Пример структуры файла приведён с заполнителями. Замените их независимыми случайными токенами из хранилища секретов.

```json
[
  {
    "application_id": "8581eb02-4437-4df8-b592-a6949dd51554",
    "shop_id": "0f9712fa-d489-4630-b19d-434f0e9cc87c",
    "users": ["0c5560f0-1b55-41f1-ae18-d8b159138f34"],
    "permissions": ["orders.read", "orders.create", "orders.cancel"],
    "tokens": ["<current>"]
  }
]
```

Gateway проверяет членство по `sub` подписанного пользовательского JWT, паре из пути и требуемому праву. Роль покупателя и переданные им заголовки магазина доступа не дают. Сервис получает служебный Bearer и `X-User-ID` из JWT. Перед выдачей результата Gateway сравнивает идентификаторы пользователя, приложения, магазина и заказа с ответом Orders. Перед отменой Gateway читает заказ и проверяет его владельца. Orders повторно проверяет владельца в транзакции.

Файл `ORDERS_ACCESS_FILE` на стороне Orders содержит те же пары, права и токены без списка `users`. Между Orders и Payments используйте другие токены и права из [контракта Payments](../../docs/adr/0010-payments-v2.md). Один токен нельзя назначить разным приложениям. Каждому независимому набору прав для пары назначайте собственные токены. При генерации используйте не менее 32 случайных байт в кодировке base64url. Минимальная длина проверяемой строки составляет 32 символа.

Для ротации сначала добавьте новый токен к старому на принимающей стороне и перезапустите получателей. На стороне отправителя поставьте новый токен первым в `tokens` и обновите все экземпляры. Проверьте запросы, затем удалите старый токен и обновите получателей. Каждый получатель принимает все токены своего разрешения, отправитель выбирает первый.

## Переменные окружения

```bash
PORT=8080                                    # Порт для прослушивания (по умолчанию 8080)
JWT_SECRET=your-secret-key                   # Секретный ключ для валидации JWT
ORDERS_SERVICE_TOKEN=                        # Общий с Orders в v1
GATEWAY_ORDERS_ACCESS_FILE=                  # Путь к файлу прав для v2
LOG_LEVEL=info                               # Уровень логирования (debug, info, warn, error)
RATE_LIMIT_RPS=100                           # Запросов в секунду
RATE_LIMIT_BURST=200                         # Максимальный burst

# URLs сервисов (опционально, есть значения по умолчанию)
AUTH_SERVICE_URL=http://localhost:8081
CATALOG_SERVICE_URL=http://localhost:8082
INVENTORY_SERVICE_URL=http://localhost:8083
ORDERS_SERVICE_URL=http://localhost:8084
PAYMENTS_SERVICE_URL=http://localhost:8085
NOTIFICATIONS_SERVICE_URL=http://localhost:8086
REPORTING_SERVICE_URL=http://localhost:8087
```

## Запуск

```bash
go run cmd/api-gateway/main.go
```

Или скомпилировать:

```bash
go build -o bin/api-gateway cmd/api-gateway/main.go
./bin/api-gateway
```

## Примеры запросов

### Регистрация (публичный эндпойнт)
```bash
curl -X POST http://localhost:8080/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"user@example.com","password":"password123"}'
```

### Получение списка товаров (требуется JWT)
```bash
curl http://localhost:8080/api/v1/products \
  -H "Authorization: Bearer YOUR_JWT_TOKEN"
```

### Health check
```bash
curl http://localhost:8080/health
```

### Metrics (Prometheus)
```bash
curl http://localhost:8080/metrics
```

## Особенности реализации

1. **X-Request-ID**: Автоматически генерируется и пробрасывается в заголовках запроса и ответа
2. **trace_id**: Генерируется для распределенного трейсинга, пробрасывается через все сервисы
3. **Rate Limiting**: Использует IP-адрес клиента для идентификации (учитывает X-Forwarded-For)
4. **CORS**: Настроен для работы с фронтендом


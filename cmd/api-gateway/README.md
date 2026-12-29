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
- `POST /api/v1/payments/webhooks/stripe` → payments-service (8085). Подпись Stripe проверяет сервис платежей по исходному телу запроса.

### Защищённые маршруты с JWT
- `/catalog/*`, `/api/v1/products/*` → catalog-service (8082)
- `/inventory/*`, `/api/v1/stocks/*`, `/api/v1/reservations/*` → inventory-service (8083)
- `/orders/*`, `/api/v1/orders/*` → orders-service (8084)
- `/notifications/*`, `/api/v1/notifications/*` → notification-service (8086)
- `/reports/*`, `/api/v1/reports/*` → reporting-service (8087)

Покупатель инициирует оплату и отменяет заказ через Orders. Gateway передаёт идентификатор из проверенного JWT и свой `X-Service-Token`. Прямые команды оплаты через Gateway закрыты.

## Переменные окружения

```bash
PORT=8080                                    # Порт для прослушивания (по умолчанию 8080)
JWT_SECRET=your-secret-key                   # Секретный ключ для валидации JWT
ORDERS_SERVICE_TOKEN=                        # Общий с Orders. Без него запросы заказов отклоняются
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


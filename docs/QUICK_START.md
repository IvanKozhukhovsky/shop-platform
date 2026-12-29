# Быстрый старт

Понадобятся Go 1.24 или новее, Docker с Compose, Task, OpenSSL, `curl` и `jq`. Выполняйте команды из корня проекта. Пример использует эмулятор и валюту USD. Реальных списаний нет.

## 1. Подготовьте локальную среду

```bash
go mod download
task secrets:init
task infra:up
task infra:ps
```

`task secrets:init` создаёт локальный файл `.env.local` с двумя случайными служебными токенами. Task загружает его автоматически, Git игнорирует. `ORDERS_SERVICE_TOKEN` связывает Gateway с Orders, `PAYMENTS_SERVICE_TOKEN` связывает Orders с Payments. Если запускаете бинарники самостоятельно, передайте им соответствующие переменные окружения.

Дождитесь готовности PostgreSQL и Kafka. Создайте схемы при первом запуске и применяйте миграции перед каждым обновлением сервисов.

```bash
task infra:schemas:init
task migrate:up
```

## 2. Запустите сервисы

Для воспроизводимого примера выставьте вероятность успеха эмулятора в 100%.

```bash
export PAYMENT_PROVIDER=mock
export PAYMENT_MOCK_CONFIG='{"authorize_success_rate":1,"capture_success_rate":1,"refund_success_rate":1}'
task all:run
```

Проверьте готовность. Во время первой сборки сервисам может потребоваться дополнительное время. Журналы находятся в `logs/`.

```bash
curl -fsS http://localhost:8080/health
curl -fsS http://localhost:8084/ready
curl -fsS http://localhost:8085/ready
```

Для запуска по отдельности используйте [команды Task](../README.md#запуск-сервисов). Для тестового Stripe см. [настройки Payments](../cmd/payments-service/README.md#stripe).

## 3. Зарегистрируйтесь и войдите

Выполните следующие примеры в одном терминале. Служебные токены остаются на сервере. Для запросов покупателя нужен только JWT.

```bash
BASE=http://localhost:8080
RUN_ID=$(date +%s)
USER_JSON=$(jq -nc --arg email "buyer-$RUN_ID@example.com" \
  '{email:$email,password:"local-demo-password"}')

curl -fsS "$BASE/auth/register" -H 'Content-Type: application/json' -d "$USER_JSON"
TOKEN=$(curl -fsS "$BASE/auth/login" -H 'Content-Type: application/json' \
  -d "$USER_JSON" | jq -er '.access_token')
```

## 4. Создайте товар и пополните склад

```bash
PRODUCT_ID=$(curl -fsS "$BASE/api/v1/products" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "$(jq -nc --arg sku "DEMO-$RUN_ID" \
    '{sku:$sku,name:"Кружка",price_cents:1250,enabled:true}')" | jq -er '.id')

curl -fsS "$BASE/api/v1/stocks/adjust" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: stock-$PRODUCT_ID" \
  -d "$(jq -nc --arg id "$PRODUCT_ID" '{product_id:$id,delta:10}')"
```

## 5. Создайте заказ и проверьте оплату

`pm_checkout` здесь служит примером для эмулятора. При работе со Stripe передавайте идентификатор PaymentMethod, полученный на клиенте.

```bash
ORDER_ID=$(curl -fsS "$BASE/api/v1/orders" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: checkout-$RUN_ID" \
  -d "$(jq -nc --arg id "$PRODUCT_ID" \
    '{items:[{product_id:$id,qty:2}],currency:"USD",payment_method:"pm_checkout"}')" \
  | jq -er '.id')
```

Первый ответ `201` означает создание заказа со статусом `pending`. Склад и платёж обрабатываются асинхронно. Повторяйте только GET, пока статус не изменится.

```bash
curl -fsS "$BASE/api/v1/orders/$ORDER_ID" -H "Authorization: Bearer $TOKEN" \
  | jq '{status,payment_status,total_cents,currency,cancellation_pending}'
```

При успешной оплате ожидаются `confirmed`, `captured` и сумма `2500` в минимальных единицах USD. Для отмены оплаченного заказа запросите полный возврат через Orders.

```bash
curl -i -X POST "$BASE/api/v1/orders/$ORDER_ID/cancel" -H "Authorization: Bearer $TOKEN"
```

`204` означает завершение отмены. При `202` дождитесь итогового статуса через GET. При `503` результат ещё неизвестен, проверьте тот же заказ позже. Подробнее см. [статусы и ошибки API](API_USAGE_GUIDE.md#заказы).

## 6. Проверки и остановка

```bash
task test:unit
task test:integration
```

Для интеграционных тестов нужен доступ к Docker. Тесты с Testcontainers запускают отдельную PostgreSQL и применяют миграции. Отсутствие Docker приводит к пропуску таких проверок.

```bash
task all:stop
task infra:down
```

Метрики доступны в [Prometheus](http://localhost:9090), панели в [Grafana](http://localhost:3000), трассировки в [Jaeger](http://localhost:16686).

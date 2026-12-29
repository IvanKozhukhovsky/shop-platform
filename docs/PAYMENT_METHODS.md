# Выбор способа при оформлении заказа

Краткий сценарий можно открыть в [примере витрины](../examples/store-checkout/README.md). Для полной интеграции настройте [магазин](STORES_V2.md) и [платёжные подключения](PAYMENT_CONNECTIONS.md). Примените миграции Orders 008, Inventory 004 и Payments 011. До приёма новых платежей замените старые обработчики Payments. Миграция сохраняет исходный формат повторов для начатых ранее авторизаций Stripe. В `ORDERS_PAYMENTS_ACCESS_FILE` и `PAYMENTS_ACCESS_FILE` добавьте `payments.methods` для чтения способов и проверки выбора. Для вызовов через Gateway нужен JWT покупателя с правом `orders.create` в этом магазине.

## Показать список

Для всех путей ниже префикс равен `/api/v2/applications/{application_id}/shops/{shop_id}`. Корзина содержит идентификаторы товаров и количества. Цена, банк, аккаунт, режим списания и сумма не задаются браузером.

```http
POST /api/v2/applications/{application_id}/shops/{shop_id}/orders/payment-methods
Content-Type: application/json

{"items":[{"product_id":"f5999988-074f-4927-ac44-ba7afcf0f503","qty":2}],"currency":"SGD"}
```

Orders считывает предложения магазина и проверяет единую валюту. Сервер вызывает приватный [POST /payments/methods](openapi/payments-v2.yaml) с рассчитанными `amount_minor` и `currency`. Оба запроса выполняют чтение. Ключ повтора для них не требуется. Пример результата на локальном стенде с двумя тестовыми возможностями приведён ниже.

```json
{
  "application_id":"00000001-0000-4000-8000-000000000001",
  "shop_id":"00000002-0000-4000-8000-000000000001",
  "amount_minor":6600,
  "currency":"SGD",
  "methods":[
    {"method_id":"card","capture_mode":"manual","instrument_required":false},
    {"method_id":"qr","capture_mode":"automatic","instrument_required":false}
  ]
}
```

Пустой массив означает, что в текущей конфигурации нет доступных вариантов. При изменении корзины запросите список заново. Для воспроизведения примера используйте `mock`, режим `test` и два элемента поля `capabilities` в манифесте.

```json
[
  {"method_id":"card","capture_mode":"manual","currencies":["SGD"],"minimum_minor":1,"maximum_minor":10000},
  {"method_id":"qr","capture_mode":"automatic","currencies":["SGD"],"minimum_minor":2500,"maximum_minor":10000}
]
```

## Подтвердить выбор

Для [сохранённой карты](SAVED_INSTRUMENTS.md) укажите `method_id=card` и `saved_instrument_id`. Для разовой оплаты передайте `method_id` и при необходимости `instrument_token`, полученный через клиентский SDK провайдера. Ввод карты выполняется на стороне провайдера. Номер карты и CVC нельзя передавать через API витрины, помещать в токен или сохранять в журнале. Для Stripe требуется токен платёжного средства. Для старых карточных клиентов сохраняется поле `payment_method`. Не передавайте его вместе с `instrument_token`.

```http
POST /api/v2/applications/{application_id}/shops/{shop_id}/orders
Content-Type: application/json
Idempotency-Key: a60f36fd-3ab9-40c6-b18b-cec8c08c8731

{"items":[{"product_id":"f5999988-074f-4927-ac44-ba7afcf0f503","qty":2}],"currency":"SGD","method_id":"qr","expected_amount_minor":6600}
```

При повторе сохраните тело и ключ. Новый запрос оформления пересчитывает корзину и повторно вызывает `/payments/methods` с выбранным `method_id` и при необходимости токеном. При отказе до создания заказа резерв не запрашивается. Payments перепроверяет подключение при создании попытки. Режим списания сервер получает из проверенного предложения. При `manual` подтверждённую авторизацию нужно списать. При `automatic` переход в `captured` уже означает списание, дополнительная команда запрещена.

Витрина передаёт показанную покупателю сумму как `expected_amount_minor` вместе с `currency`. Это дополнительное условие для оформления. Сервер всегда получает цены из Catalog. Если итог изменился, запрос будет отклонён до резерва. Обновите список и получите подтверждение покупателя ещё раз.

## Получить результат

После оформления сохраните UUID заказа. Прочитайте `GET /orders/{id}` с действующим JWT владельца. При `requires_action` выполняйте только действие из актуального ответа и только до `expires_at`. Оно относится к текущей попытке. Не кэшируйте ответ и не помещайте поля действия в телеметрию, логи, локальное хранилище или сообщения Kafka.

| Тип | Разрешённое поле | Что делает витрина |
|---|---|---|
| `sdk` | `client_secret` | Передаёт значение соответствующему SDK. |
| `redirect` | `url` | Открывает полученную HTTPS-ссылку провайдера. |
| `qr` | `payload` | Кодирует данные локально в QR без передачи внешнему генератору. |

Возврат на страницу, сканирование QR и истечение срока показа не подтверждают списание. Повторно читайте заказ после возврата или перезагрузки. При неопределённом исходе дождитесь сверки. Подтверждайте покупку только после зафиксированного `confirmed` с `payment_status=captured`. Для локальной проверки ветки `automatic` адаптер mock немедленно возвращает успешное списание. Для ожидания уведомления и имитации отказов используйте [QR-стенд](QR_SIMULATOR.md).

Повтор после отказа описан в [правилах резерва и смены способа](PAYMENT_ATTEMPTS.md).

## Проверить

```bash
go test -tags=integration -race -count=1 ./internal/checkout -run TestScopedCheckout
go test ./docs/contracts/payments ./internal/common/paymentv2
node --test examples/store-checkout/*.test.mjs
```

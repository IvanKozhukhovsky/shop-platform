# События Kafka при оформлении заказа

Здесь описаны действующие события. Для будущих интеграций см. [проект Payments v2](adr/0010-payments-v2.md) и [схему событий v2](contracts/payments/event-v2.schema.json).

[Оболочка события](../internal/common/kafka/event.go) содержит версию схемы, время возникновения, идентификаторы события и сущности, а также полезную нагрузку `data`. Поле `trace_id` необязательно.

```json
{
  "event_type": "payment.captured",
  "event_id": "28e649cd-6a78-46bf-9677-91c150586a32",
  "aggregate_id": "990e8400-e29b-41d4-a716-446655440004",
  "occurred_at": "2026-01-15T10:00:00Z",
  "schema_version": 1,
  "data": {
    "payment_id": "990e8400-e29b-41d4-a716-446655440004",
    "order_id": "660e8400-e29b-41d4-a716-446655440001",
    "amount_cents": 2500,
    "currency": "USD",
    "status": "captured"
  }
}
```

## События Orders в `orders.events`

Ключ Kafka и `aggregate_id` совпадают с `order_id`. Все события содержат `order_id`, `user_id`, `total_cents` и `currency`. После создания заказа передаются также `previous_status` и, если попытка оплаты уже создана, `payment_id`.

| Событие | Дополнительные поля и действие |
| --- | --- |
| `order.created` | В `items` передаются `product_id` и `qty`. Inventory резервирует все позиции. Reporting учитывает заказ как `pending`. |
| `order.confirmed` | Списание подтверждено. Reporting учитывает выручку один раз, в валюте заказа за день подтверждения по UTC. |
| `order.failed` | Поле `reason` объясняет отказ. Inventory снимает резерв. |
| `order.cancelled` | Поле `reason` указывает причину отмены. Inventory снимает резерв. Для ранее подтверждённого заказа Reporting вычитает продажу за день её учёта. |

Notification ставит в очередь уведомления о подтверждении, отказе и отмене. Reporting изменяет выручку только по событиям заказов. Отдельный `payment.refunded` может относиться к списанию при отмене ещё не подтверждённого заказа.

## События Inventory в `inventory.events`

Ключом служит `order_id`, кроме `inventory.adjusted` с ключом `product_id`.

| Событие | Поля `data` |
| --- | --- |
| `inventory.adjusted` | `product_id`, `delta`, `qty` |
| `inventory.reserved` | `order_id`, массив `reservations` с `reservation_id`, `product_id` и `qty` |
| `inventory.insufficient` | `order_id`, массив `items` с `product_id` и `qty`, `reason=insufficient_stock` |
| `inventory.released` | `order_id`, `source_event`, `action=released_reservations` |
| `inventory.reservation_released` | `order_id`, `reservation_id`, `product_id`, `qty` |

Inventory сохраняет решение по паре `order_id` и источника резерва. Ручные HTTP-резервы изолированы от заказов и не публикуют `inventory.reserved` или `inventory.insufficient`. Orders сверяет состав заказа с событием резерва или отказа. После полного резерва Orders сохраняет `payment_id` и команду авторизации до вызова Payments. При нехватке товара заказ переходит в `failed`.

## События Payments в `payments.events`

Ключ Kafka и `aggregate_id` совпадают с `payment_id`. Все события содержат `payment_id`, `order_id`, `amount_cents`, `currency` и `status`. Orders сверяет их с текущей попыткой оплаты. Токен `payment_method`, `client_secret` и URL подтверждения в Kafka не передаются.

| Событие | Статус платежа | Реакция Orders |
| --- | --- | --- |
| `payment.authorized` | `authorized` | Запросить списание или снять авторизацию при отмене. |
| `payment.captured` | `captured` | Подтвердить заказ или вернуть деньги, если отмена уже началась. |
| `payment.failed` | `failed` | Завершить заказ с отказом либо закончить начатую отмену. Поле `reason` содержит причину отказа. |
| `payment.voided` | `voided` | Завершить отмену. Если покупатель не запрашивал отмену, заказ завершается с отказом. |
| `payment.refunded` | `refunded` | Завершить отмену после возврата. |
| `payment.refund_failed` | `captured` | Снять признак ожидаемой отмены. Списание сохраняется. Причина передаётся в `reason`. |

Для обоих исходов возврата `operation_key_sha256` связывает событие с конкретной попыткой возврата. Orders применяет итоговый HTTP-ответ или событие, учитывая уже выполненные переходы. Промежуточные состояния `requires_action`, `processing` и `refund_pending` возвращаются в HTTP с кодом `202`. Для них отдельные события не публикуются. Payments получает итог через вебхук или периодическую проверку статуса.

## Повторная доставка и DLQ

Изменение данных и запись события в outbox происходят в одной транзакции. После сбоя возможна повторная публикация с теми же `event_id` и `occurred_at`. Потребителю нужно распознавать дубли и проверять допустимость переходов. Между разными топиками общего порядка нет.

Новая группа читает с начала доступной истории. [Общий обработчик](../internal/common/kafka/consumer.go) делает до пяти попыток обработки с паузами 1, 2, 4 и 8 секунд. При повторяющейся ошибке он переносит исходное сообщение в `<topic>.<consumer-group>.dlq`, например `payments.events.orders-service.dlq`. Некорректный JSON попадает туда сразу. Заголовок `source_offset` хранит исходную пару `partition:offset`. Обработчик отмечает сообщение после успеха или подтверждения записи в DLQ.

Потребитель сверяет тип и версию события с топиком. Например, `payment.captured` из `inventory.events` попадёт в DLQ. На брокере ограничьте право записи в каждый основной топик соответствующим сервисом. Если автоматическое создание топиков отключено, заранее создайте DLQ для каждой пары топика и группы и разрешите запись потребителю. При повторной обработке сохраните исходный ключ Kafka и `event_id`.

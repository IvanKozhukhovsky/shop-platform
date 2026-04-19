# Kafka Event Contracts — Order Saga (Single Source of Truth)

Оболочка события задаётся в `internal/common/kafka/event.go`:

```json
{
  "event_type": "...",
  "event_id": "...",
  "aggregate_id": "...",
  "occurred_at": "...",
  "data": {...},
  "trace_id": "...",
  "schema_version": 1
}
```

---

## 1. `orders.events` (Producer: orders-service)

| eventType         | topic           | key / aggregate_id | Producer | data (обязательные поля)                                          | Consumer(ы)                                | Действие                                                  |
| ----------------- | --------------- | ------------------ | -------- | ----------------------------------------------------------------- | ------------------------------------------ | --------------------------------------------------------- |
| `order.created`   | `orders.events` | `order_id`        | orders   | `order_id`, `user_id`, `total_cents`, `items:[{product_id, qty}]`   | inventory                                  | зарезервировать склад под заказ                           |
| `order.failed`    | `orders.events` | `order_id`        | orders   | `order_id`, `reason`                                              | inventory, reporting, notification         | inventory освобождает резервы; reporting/notify фиксируют |
| `order.cancelled` | `orders.events` | `order_id`        | orders   | `order_id`, `reason`                                              | inventory, reporting, notification         | inventory освобождает резервы; reporting/notify фиксируют |
| `order.confirmed` | `orders.events` | `order_id`        | orders   | `order_id`                                                        | reporting, notification *(опц. inventory)* | финализация (опц. commit резервов)                        |

Все события по заказу ключуются `order_id` для порядка в одной партиции Kafka.

---

## 2. `inventory.events` (Producer: inventory-service)

| eventType                         | topic              | key / aggregate_id | Producer  | data (обязательные поля)                                                             | Consumer(ы)        | Действие                                    |
| --------------------------------- | ------------------ | ------------------ | --------- | ------------------------------------------------------------------------------------ | ------------------ | ------------------------------------------- |
| `inventory.reserved`              | `inventory.events` | `order_id`         | inventory | `order_id`, `reservations:[{reservation_id, product_id, qty}]` *(или `items`)*       | orders             | orders → authorize payment (1 раз на заказ) |
| `inventory.insufficient`          | `inventory.events` | `order_id`         | inventory | `order_id`, `items`, `reason="insufficient_stock"`                                    | orders             | orders → `order.failed`                     |
| `inventory.released`              | `inventory.events` | `order_id`         | inventory | `order_id`, `source_event`, `action="released_reservations"`                          | *(опц.)* reporting | отражение в отчётах                        |
| `inventory.reservation_released` | `inventory.events` | `order_id`         | inventory | `reservation_id`, `order_id`, `product_id`, `qty`                                     | *(опц.)* reporting | освобождение 1 резерва                      |

Важно: **ровно одно** `inventory.reserved` на заказ, иначе orders будет делать authorize/capture несколько раз.

---

## 3. `payments.events` (Producer: payments-service)

| eventType            | topic             | key / aggregate_id            | Producer | data (обязательные поля)                                       | Consumer(ы)       | Действие                   |
| -------------------- | ----------------- | ----------------------------- | -------- | -------------------------------------------------------------- | ----------------- | -------------------------- |
| `payment.authorized` | `payments.events` | `payment_id` *(или order_id)* | payments | `payment_id`, `order_id`, `amount_cents`, `currency`, `status` | orders, reporting | orders → capture           |
| `payment.captured`   | `payments.events` | `payment_id`                  | payments | `payment_id`, `order_id`, `amount_cents`, `status`             | orders, reporting | orders → `order.confirmed` |
| `payment.failed`     | `payments.events` | `payment_id`                  | payments | `payment_id`, `order_id`, `amount_cents`, `status`, `reason`   | orders, reporting | orders → `order.failed`    |
| `payment.refunded`   | `payments.events` | `payment_id`                  | payments | `payment_id`, `order_id`, `amount_cents`, `status`             | reporting         | отражение возврата         |
| `payment.voided`     | `payments.events` | `payment_id`                  | payments | `payment_id`, `order_id`, `amount_cents`, `status`, `trace_id` | reporting         | отмена авторизации (hold) |

Рекомендуется key=`payment_id` (платежи — отдельный агрегат). В `data` должны быть и `payment_id`, и `order_id`.

---

## 4. Корректный флоу саги после правок

1. Orders создаёт заказ → `order.created`
2. Inventory получает `order.created` → резерв: успех → `inventory.reserved`, провал → `inventory.insufficient`
3. Orders получает `inventory.reserved` → вызов payments `/authorize`, сохранение `payment_id`
4. Payments пишет outbox → `payment.authorized`
5. Orders получает `payment.authorized` → вызов `/capture` **по payment_id**
6. Payments → `payment.captured`
7. Orders → `order.confirmed`
8. При `order.failed` / `order.cancelled` → inventory освобождает резервы и публикует `inventory.released`
9. Отмена заказа в статусе **pending** с сохранённым `payment_id`: orders вызывает payments **`/void`** (не refund) → `payment.voided`; при **confirmed** — **`/refund`** как раньше

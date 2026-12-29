# Payments Service

Для нескольких магазинов используйте [настройку Payments v2](../../docs/PAYMENTS_V2.md) и [OpenAPI](../../docs/openapi/payments-v2.yaml). При заданном `PAYMENTS_ACCESS_FILE` сервис включает v2, команды v1 отключены. Ниже приведена конфигурация v1.

Сервис выполняет авторизацию, полное списание, отмену авторизации и полный возврат. Он слушает порт `8085`, хранит данные в схеме PostgreSQL `payments` и публикует события в Kafka `payments.events`. Оба подключения нужны при запуске и для `GET /ready`.

Покупатель создаёт [заказ через Gateway](../../docs/API_USAGE_GUIDE.md#заказы). Сумму рассчитывает Orders по ценам каталога. Браузеру не нужны секреты микросервисов и права на списание или возврат.

## Запуск и выбор провайдера

Из корня проекта после [подготовки инфраструктуры](../../docs/QUICK_START.md) выполните `task svc:payments:run`. Локально можно предсказуемо проверить успешную оплату и возврат без обращения к Stripe.

```bash
export PAYMENT_PROVIDER=mock
export PAYMENT_MOCK_CONFIG='{"authorize_success_rate":1,"capture_success_rate":1,"refund_success_rate":1}'
task svc:payments:run
```

| Переменная | Назначение |
| --- | --- |
| `PAYMENTS_SERVICE_TOKEN` | Обязательный общий секрет Orders и Payments. Для локальной разработки его создаёт `task secrets:init`. |
| `PAYMENT_PROVIDER` | Для новых платежей выберите `mock` или `stripe`. Вне production по умолчанию `mock`. При `ENV=production` значение обязательно. |
| `PAYMENT_MOCK_CONFIG` | JSON с вероятностями успеха. По умолчанию авторизация 0,85, списание 0,95, возврат 0,98. |
| `PAYMENT_STRIPE_SECRET_KEY` | Серверный ключ Stripe. При его наличии адаптер Stripe подключается даже с `PAYMENT_PROVIDER=mock` для обслуживания прежних платежей. |
| `PAYMENT_STRIPE_WEBHOOK_SECRET` | Секрет подписи вебхука. Обязателен вместе с серверным ключом при подключении Stripe. |
| `PAYMENT_STRIPE_USE_SDK` | Укажите `true`, если следующие действия после подтверждения платежа выполняет клиентский SDK Stripe. По умолчанию `false`. |
| `PAYMENT_STRIPE_RETURN_URL` | Необязательный HTTPS-адрес возврата покупателя. Без него адаптер отключает способы, требующие перенаправления. |
| `PAYMENT_STRIPE_API_BASE` | Адрес тестового HTTP-сервера для локальных проверок. В production разрешён только `https://api.stripe.com`. |
| `DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_TOPIC` | Подключение к PostgreSQL, адреса брокеров через запятую и топик публикации. Подписчики магазина ожидают `payments.events`. |
| `IDEMPOTENCY_TTL` | Срок хранения завершённых ответов, по умолчанию `24h`. |

Провайдер фиксируется при создании платежа. При смене провайдера сохраните доступ к прежнему до завершения всех операций и возвратов. Маршрутизации по магазину и выбора адаптера из клиентского запроса нет. Для нового адаптера реализуйте `PaymentProvider` и зарегистрируйте его в [реестре](../../internal/payments/registry.go). Асинхронные уведомления и сверку нужно адаптировать отдельно.

## Stripe

Для первых проверок используйте тестовые ключи. Клиентская интеграция передаёт идентификатор PaymentMethod вида `pm_…`. Номера карт и CVC в магазин не передаются. Адаптер создаёт PaymentIntent с ручным списанием, поэтому пригодны методы, поддерживающие этот сценарий.

Если клиент использует Stripe.js или SDK Stripe для iOS или Android, включите `PAYMENT_STRIPE_USE_SDK=true`. При [создании PaymentIntent](https://docs.stripe.com/api/payment_intents/create#create_payment_intent-use_stripe_sdk) сервер отправит `confirm=true` и `use_stripe_sdk=true`. Для `requires_action` передайте `client_secret` в [stripe.handleNextAction](https://docs.stripe.com/js/payment_intents/handle_next_action) в браузере. Повторное подтверждение на сервере не требуется. Если клиент обрабатывает только перенаправления, оставьте `false` и задайте `PAYMENT_STRIPE_RETURN_URL`.

Настройте в Stripe `POST https://<домен-gateway>/api/v1/payments/webhooks/stripe`. Сервис принимает следующие события.

- `payment_intent.amount_capturable_updated`, `payment_intent.succeeded`, `payment_intent.payment_failed`, `payment_intent.canceled`
- `refund.created`, `refund.updated`, `refund.failed`, `charge.refund.updated`

Gateway передаёт исходное тело и `Stripe-Signature`. Payments проверяет подпись и время с допуском 5 минут. Ответ `204` означает, что запрос обработан или событие не требует изменений. `400` указывает на ошибку подписи или формата. При `503` требуется повторная доставка. Payments также проверяет отложенные результаты у Stripe, если уведомление не пришло.

При `requires_action` интерфейс покупателя получает `client_secret` или `next_action_url` через его заказ. Подтверждайте результат по статусу заказа после обработки ответа провайдера. Не записывайте секреты и платёжные токены в логи.

## Внутренний HTTP API

Базовый путь `/api/v1/payments` на Payments. Для всех операций в таблице нужен `X-Service-Token` со значением `PAYMENTS_SERVICE_TOKEN`. Каждый POST принимает JSON и непустой `Idempotency-Key` длиной до 255 байт.

| Метод | Назначение и тело |
| --- | --- |
| `POST /authorize` | `order_id`, положительный `amount_cents`, `currency` и для Stripe `payment_method`. Orders заранее выделяет и передаёт UUID `payment_id` для сопоставления ответов с попыткой оплаты. |
| `POST /capture` | `payment_id` авторизованного платежа. Списание всей суммы. |
| `POST /void` | `payment_id` платежа со статусом `authorized` или `requires_action`. |
| `POST /refund` | `payment_id` платежа со статусом `captured`. Возврат всей суммы. |
| `GET /{payment_id}` | Текущее состояние платежа в локальной БД. |

Успешные ответы содержат `payment_id`, `order_id`, `amount_cents`, `currency`, `status`. Команда возвращает `200` с результатом или `202` для `processing`, `requires_action`, `refund_pending`. При `400` проверьте формат, при `401` служебный токен, при `404` идентификатор. `402` означает отказ. При `409` различайте занятую операцию, повторное использование ключа с другими параметрами и недопустимый переход состояния.

При тайм-ауте или `503` повторяйте ту же команду с тем же ключом и телом. Результат последующего вебхука узнавайте через GET или [события](../../docs/EVENT_CONTRACTS.md). Повтор исходного POST может вернуть ранее сохранённый ответ.

## Миграции и восстановление

Примените `task migrate:up` до запуска обновлённых сервисов. Для отдельной базы Payments нужны все миграции из [infra/sql/payments](../../infra/sql/payments), включая `003` для имени столбца `response_status` и `005` для операций, возвратов и стабильных идентификаторов событий. До применения `005` проверьте уникальность непустых `transaction_id` в пределах `provider_name`. Старый ключ без отпечатка запроса вызывает конфликт.

Payments сохраняет идентификатор операции до отправки запроса провайдеру. При сбое фоновый обработчик возобновляет незавершённую операцию с исходным идентификатором. Изменение статуса и запись события фиксируются в одной транзакции.

**Операции без ответа старше 23 часов требуют ручной сверки.** Для поиска используйте запрос к БД Payments.

```sql
SELECT operation_id, payment_id, operation, created_at
FROM payments.idempotency_keys
WHERE response_status = 0 AND created_at < now() - interval '23 hours'
ORDER BY created_at;
```

Сопоставьте `operation_id` и `payment_id` с журналом провайдера, проверьте сумму, валюту и результат. До выяснения результата сохраните запись операции и исходный ключ. Новый ключ может привести к повторному списанию.

## Проверка

Для сценариев с вебхуками и 3-D Secure используйте [изолированный стенд](../../tools/stripe-sandbox/README.md). Внешний тестовый аккаунт подключается только при явном выборе режима Stripe. Перед обновлением общей базы проверьте [незавершённые операции](../../infra/preflight/README.md).

```bash
go test ./internal/payments ./internal/orders ./cmd/api-gateway
go test -count=1 -tags=integration ./internal/payments ./internal/checkout
```

Интеграционным тестам нужен Docker. `TestCheckout` использует PostgreSQL и реальные обработчики HTTP. Цену товара, доставку Kafka и API Stripe заменяет тестовый код. Денежных операций в Stripe этот тест не совершает.

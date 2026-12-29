# Shop Platform - Микросервисная E-Commerce платформа

Упрощенная e-commerce платформа на базе микросервисной архитектуры, разделенная на отдельные сервисы для автономной работы команд.

## Архитектура

### Сервисы

- **auth-service** (8081) - Аутентификация, JWT, управление пользователями
- **catalog-service** (8082) - Товары, поиск, CRUD операции
- **inventory-service** (8083) - Остатки, резервирование
- **orders-service** (8084) - Заказы, саги
- **payments-service** (8085) - Платежи через эмулятор или Stripe, отмены и возвраты
- **notification-service** (8086) - Уведомления
- **reporting-service** (8087) - Аналитика, read-model
- **api-gateway** (8080) - Единая точка входа

### Инфраструктура

- **PostgreSQL** (5433 с хоста, 5432 в контейнере) - Основная БД с схемами для каждого сервиса
- **Kafka** (9092) - Асинхронная коммуникация
- **Prometheus** (9090) - Метрики
- **Grafana** (3000) - Визуализация метрик
- **Jaeger** (16686) - Трассировка
- **OpenTelemetry Collector** (4317/4318) - Сбор телеметрии

## Документация

- **[Быстрый старт](docs/QUICK_START.md)** - Начало работы с платформой
- **[Руководство по API](docs/API_USAGE_GUIDE.md)** - Полное руководство по использованию API
- **[Payments Service](cmd/payments-service/README.md)** — провайдеры, вебхук Stripe, внутренний API и сверка операций
- **[Контракты Kafka](docs/EVENT_CONTRACTS.md)** — события заказа, резерва и оплаты, повторы и DLQ
- **[Настройка и перенос на Payments v2](docs/PAYMENTS_V2.md)** — приложения, магазины, попытки оплаты, схемы HTTP и Kafka и проверяемые примеры
- **[Автономный запуск Payments](docs/PAYMENTS_STANDALONE.md)** — отдельные PostgreSQL и Kafka, проверка двух магазинов, откат и [пример независимого клиента](examples/independent-client/README.md)
- **[Подключение магазинов](docs/STORES_V2.md)** — права покупателей и сотрудников, валюты, остатки, отчёты и получатели уведомлений
- **[Выбор способа оплаты](docs/PAYMENT_METHODS.md)** — запрос вариантов для корзины, оплата и восстановление статуса
- **[Сохранённые карты](docs/SAVED_INSTRUMENTS.md)** — согласие покупателя, проверка привязки, повторная оплата и отзыв
- **[Локальная оплата по QR](docs/QR_SIMULATOR.md)** — имитатор, подтверждение, сбои и возврат
- **[Резерв и повтор оплаты](docs/PAYMENT_ATTEMPTS.md)** — срок, повтор после отказа и возврат позднего списания
- **[Частичные возвраты](docs/PARTIAL_REFUNDS.md)** — доступный остаток, защита от повторов и корректировка отчётности
- **[Подключения платёжных провайдеров](docs/PAYMENT_CONNECTIONS.md)** — выбор аккаунта, смена настроек, подписанные события и обслуживание старых платежей
- **[Сверка платежей и повторная доставка событий](docs/PAYMENT_RECONCILIATION.md)** — оповещения, действия оператора и аудит Payments v2
- **[Kafka Consumer Lag](docs/kafka-consumer-lag-guide.md)** - Работа с Kafka и consumer lag
- **[Kafka HA / топики](docs/KAFKA_HA.md)** - кластер, репликация, партиции
- **[PostgreSQL: масштабирование и пулы](docs/DATA_TIER_POSTGRES.md)** - реплики, лимиты `DB_POOL_*`
- **[Логи и trace_id](docs/LOG_AGGREGATION.md)** - корреляция с трейсами
- **[OpenTelemetry Troubleshooting](docs/otel-troubleshooting.md)** - Решение проблем с трейсингом
- **[GitOps и секреты](deploy/k8s/gitops/README.md)** - Argo CD, External Secrets
- **OpenAPI** (`docs/openapi/`) — спецификации сервисов и агрегат **[API Gateway](docs/openapi/api-gateway.yaml)** (все маршруты через единую точку входа)

## Быстрый старт

### Требования

- Go 1.24 (соответствует go.mod)
- Docker & Docker Compose
- Task (taskfile.dev) - для управления задачами
- OpenSSL для генерации локальных токенов
- `curl` и `jq` для примеров API
- golang-migrate (Task запускает через `go run`)
- golangci-lint (для линтинга)

### Зависимости и служебные токены

```bash
go mod download
task secrets:init
```

Task загружает `.env.local` с двумя случайными токенами. Этот файл исключён из Git. Orders требует оба токена, Payments требует `PAYMENTS_SERVICE_TOKEN`. Gateway передаёт в Orders `ORDERS_SERVICE_TOKEN` и идентификатор пользователя из JWT. В production установите секреты через окружение сервисов.

### Запуск инфраструктуры

```bash
# Запуск всей инфраструктуры (Postgres, Kafka, Prometheus, Grafana, Jaeger)
task infra:up

# Создание схем БД (при первом запуске инфраструктуры)
task infra:schemas:init

# Применение миграций
task migrate:up

# Или применить миграции для конкретной схемы
task migrate:up:auth
task migrate:up:catalog
task migrate:up:inventory
task migrate:up:orders
task migrate:up:payments
task migrate:up:notifications
task migrate:up:reporting
```

При обновлении примените все миграции до запуска новых бинарников. Для обработки заказов нужны схемы Orders до `009`, Payments до `012`, Inventory и Reporting до `004`, Catalog и Notifications до `003` включительно. Старые агрегаты Reporting сохраняются в USD. Для восстановления ранее пропущенных сумм потребуется история заказов.

### Обновление действующего магазина

Для общей БД перед первой миграцией выполните [проверку предыдущей версии](infra/preflight/README.md). На изолированном стенде можно [проверить оплату и возврат](tools/stripe-sandbox/README.md) командой `task test:stripe` без аккаунта Stripe.

1. Приостановите оформление новых заказов и дождитесь обработки старых событий в Kafka и outbox. Сверьте оставшиеся заказы `pending` с провайдером. Старые события платежей могут не содержать сумму, валюту и идентификатор попытки, которые теперь проверяет Orders. Повторное списание для таких заказов вручную запускать нельзя без проверки результата предыдущей попытки.
2. Проверьте уникальность непустых `transaction_id` внутри каждого `provider_name` в Payments. Сохраните резервную копию баз. Все существующие резервы Inventory миграция относит к Orders. Если использовались ручные резервы, сверьте их до обновления.
3. Остановите старые процессы, примените миграции и запустите согласованные версии сервисов с настроенными токенами. Проверьте [тестовый заказ](docs/QUICK_START.md#5-создайте-заказ-и-проверьте-оплату) и [очереди ошибок](docs/EVENT_CONTRACTS.md#повторная-доставка-и-dlq) до возобновления приёма заказов.

Один экземпляр платформы обслуживает один магазин с одной валютой каталога. Для независимых магазинов разделяйте базы, топики Kafka, учётные данные провайдера и служебные токены. Маршрутизация платежей по магазину в общем развёртывании пока отсутствует.

### Запуск сервисов

```bash
# Запуск отдельного сервиса
task svc:auth:run
task svc:catalog:run
task svc:inventory:run
task svc:orders:run
task svc:payments:run
task svc:notify:run
task svc:reporting:run
task svc:gateway:run

# Запуск всех сервисов параллельно
task all:run
```

### Оплата заказа

Покупатель передаёт `items` и при работе со Stripe токен `payment_method` вида `pm_…` в `POST /api/v1/orders`. Orders рассчитывает сумму по каталогу. `ORDERS_CURRENCY` задаёт единственную валюту цен, по умолчанию USD. Текущий результат виден в `GET /api/v1/orders/{id}`. Для отмены используйте `POST /api/v1/orders/{id}/cancel`.

Gateway принимает от Stripe только `POST /api/v1/payments/webhooks/stripe`. Платёжные команды доступны по внутренней сети с отдельным служебным токеном. Локально по умолчанию работает `mock`. Для Stripe потребуются `PAYMENT_STRIPE_SECRET_KEY` и `PAYMENT_STRIPE_WEBHOOK_SECRET`. [Пример полного заказа](docs/QUICK_START.md) использует эмулятор.

### Тестирование API

```bash
# Проверка создания товара и заказа в режиме mock
./scripts/test-api.sh

# Создание тестовых событий в Kafka
./scripts/create-kafka-events.sh
```

### Остановка сервисов и инфраструктуры

```bash
task all:stop
task infra:down
```

## Разработка

### Тестирование

```bash
# Тесты без тега integration с проверкой гонок и покрытием
task test

# Только unit-тесты
task test:unit

# Интеграционные тесты с Docker и временной PostgreSQL
task test:integration

# Проверка заказа с mock и локальной имитацией Stripe
go test -count=1 -tags=integration ./internal/checkout
```

### Линтинг

```bash
# Проверка
task lint

# Автоисправление
task lint:fix
```

### Сборка

```bash
# Сборка бинарников
task build

# Сборка Docker-образов
task build:docker
```

### Нагрузочное тестирование

```bash
task load  # Использует hey для нагрузки на /orders
```

## Структура проекта

```
.
├── cmd/                    # Точки входа сервисов
│   ├── auth-service/
│   ├── catalog-service/
│   ├── inventory-service/
│   ├── orders-service/
│   ├── payments-service/
│   ├── notification-service/
│   ├── reporting-service/
│   └── api-gateway/
├── internal/               # Внутренние пакеты
│   ├── common/            # Общие утилиты
│   │   ├── idempotency/   # Идемпотентность
│   │   ├── retry/         # Ретраи с backoff
│   │   ├── circuitbreaker/ # Circuit breaker
│   │   ├── kafka/         # Kafka producer/consumer
│   │   └── logger/        # Логирование
│   └── [service]/         # Логика сервисов
├── infra/
│   └── sql/               # Миграции БД по схемам
│       ├── auth/
│       ├── catalog/
│       ├── inventory/
│       ├── orders/
│       ├── payments/
│       ├── notifications/
│       └── reporting/
├── deploy/
│   ├── compose/           # Docker Compose файлы
│   ├── docker/            # Dockerfile'ы сервисов
│   └── k8s/               # Kubernetes манифесты (kustomize)
│       ├── base/
│       └── overlays/
│           ├── development/
│           └── production/
├── docs/
│   ├── QUICK_START.md           # Быстрый старт
│   ├── API_USAGE_GUIDE.md       # Полное руководство по API
│   ├── kafka-consumer-lag-guide.md  # Работа с Kafka
│   ├── otel-troubleshooting.md  # Решение проблем с OpenTelemetry
│   └── openapi/                 # OpenAPI спецификации
├── .github/
│   └── workflows/         # CI/CD pipelines
├── Taskfile.yml           # Задачи для task
└── Makefile               # Альтернативные команды
```

## Общие утилиты

### Идемпотентность

В Payments за повторяемость команды отвечает журнал операций. Для обычных задач есть отдельный обработчик `internal/common/idempotency`.

```go
handler := idempotency.NewHandler(store, logger, 24*time.Hour)
result, err := handler.Execute(ctx, idempotencyKey, func() ([]byte, error) {
    // Ваша операция
    return performOperation()
})
```

### Ретраи

Используйте `internal/common/retry` для автоматических повторов:

```go
retrier := retry.NewRetrier(retry.Config{
    MaxAttempts:  3,
    InitialDelay: 100 * time.Millisecond,
    Strategy:     retry.BackoffExponential,
})

err := retrier.Do(ctx, func() error {
    return callExternalService()
})
```

### Circuit Breaker

Используйте `internal/common/circuitbreaker` для защиты от каскадных отказов:

```go
cb := circuitbreaker.NewCircuitBreaker(circuitbreaker.DefaultConfig())

err := cb.Execute(ctx, func() error {
    return callService()
})
```

## Kubernetes

### Развертывание

Подготовьте [секреты и миграции](deploy/k8s/README.md). В `orders-secrets` и `payments-secrets` укажите разные значения `service-token`. В production выберите `mock` или `stripe` через `payments-secrets/provider`. Для Stripe также задайте `stripe-secret-key` и `stripe-webhook-secret`. Выберите одну среду для развёртывания.

```bash
# Development
kubectl apply -k deploy/k8s/overlays/development

# Production
kubectl apply -k deploy/k8s/overlays/production
```

Манифесты используют kustomize для управления конфигурациями.

## CI/CD

[GitHub Actions](.github/workflows/ci.yml) проверяет код линтером, собирает бинарники сервисов, запускает тесты с детектором гонок, проверяет нагрузку на `/health` шлюза и выполняет интеграционные тесты с Testcontainers.

## Порты сервисов

- API Gateway: 8080
- Auth Service: 8081
- Catalog Service: 8082
- Inventory Service: 8083
- Orders Service: 8084
- Payments Service: 8085
- Notification Service: 8086
- Reporting Service: 8087

## Порты инфраструктуры

- PostgreSQL: 5433 (внешний порт, внутренний 5432)
- Kafka: 9092
- Prometheus: 9090
- Grafana: 3000 (admin/admin)
- Jaeger UI: 16686
- Kafka Exporter: 9308
- OTEL Collector: 8888 (метрики)

## События Kafka

Топики сервисов

- `orders.events`
- `inventory.events`
- `payments.events`
- `catalog.events`

Формат сообщений и порядок обработки описаны в [контрактах событий](docs/EVENT_CONTRACTS.md). Для необработанных сообщений используется `<topic>.<consumer-group>.dlq`.

## Лицензия

MIT




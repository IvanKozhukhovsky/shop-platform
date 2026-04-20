# Shop Platform - Микросервисная E-Commerce платформа

Упрощенная e-commerce платформа на базе микросервисной архитектуры, разделенная на отдельные сервисы для автономной работы команд.

## Архитектура

### Сервисы

- **auth-service** (8081) - Аутентификация, JWT, управление пользователями
- **catalog-service** (8082) - Товары, поиск, CRUD операции
- **inventory-service** (8083) - Остатки, резервирование
- **orders-service** (8084) - Заказы, саги
- **payments-service** (8085) - Платежи (эмулятор)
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
- golang-migrate (для миграций БД)
- golangci-lint (для линтинга)

### Установка зависимостей

```bash
go mod download
```

### Запуск инфраструктуры

```bash
# Запуск всей инфраструктуры (Postgres, Kafka, Prometheus, Grafana, Jaeger)
task infra:up

# Создание схем БД (обязательно после первого запуска)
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

### Тестирование API

```bash
# Автоматический тест создания товара и заказа
./scripts/test-api.sh

# Создание тестовых событий в Kafka
./scripts/create-kafka-events.sh
```

### Остановка инфраструктуры

```bash
task infra:down
```

## Разработка

### Тестирование

```bash
# Все тесты
task test

# Только unit-тесты
task test:unit

# Интеграционные тесты (требует запущенной инфраструктуры)
task test:integration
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

Используйте `internal/common/idempotency` для обеспечения идемпотентности операций:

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

```bash
# Development
kubectl apply -k deploy/k8s/overlays/development

# Production
kubectl apply -k deploy/k8s/overlays/production
```

Манифесты используют kustomize для управления конфигурациями.

## CI/CD

GitHub Actions автоматически:
1. Линтинг кода
2. Запуск тестов
3. Сборка Docker-образов
4. Публикация в Container Registry

См. `.github/workflows/ci.yml`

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

Топики:
- `orders.events`
- `inventory.events`
- `payments.events`
- `catalog.events`
- `notifications.events`

Формат событий описан в архитектурной документации проекта.

## Лицензия

MIT




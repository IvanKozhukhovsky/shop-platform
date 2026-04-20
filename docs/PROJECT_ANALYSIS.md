# Обзор проекта Shop Platform

Репозиторий: архитектура, функциональность, развёртывание и направления развития.

---

## 1. Особенности проекта

### Архитектура

**Shop Platform** — **микросервисная e-commerce платформа** на **Go 1.24**, с разделением по доменам.

**Ключевые особенности:**

| Особенность | Описание |
|-------------|----------|
| **Микросервисы** | 8 сервисов: api-gateway, auth, catalog, inventory, orders, payments, notification, reporting. У каждого своя схема в общей PostgreSQL. |
| **Единая точка входа** | API Gateway (порт 8080): маршрутизация, JWT, rate limiting, проксирование к сервисам. |
| **Асинхронная коммуникация** | Kafka для событий (orders, inventory, payments, catalog, notifications). |
| **Transactional Outbox** | Каталог, заказы и платежи пишут события в outbox в той же транзакции, что и бизнес-данные; отдельный процесс публикует в Kafka. |
| **Observability** | Prometheus, Grafana, Jaeger, OpenTelemetry Collector. |
| **Устойчивость** | Retry с backoff, circuit breaker, идемпотентность (в т.ч. для складских операций). |
| **Идемпотентность** | Заголовок `Idempotency-Key` для критичных операций. |

### Стек

- **Язык:** Go 1.24  
- **БД:** PostgreSQL 16 (одна БД, схемы: auth, catalog, inventory, orders, payments, notifications, reporting)  
- **Очереди:** Apache Kafka  
- **Кэш/лимиты:** Redis  
- **HTTP:** Chi, CORS  
- **Аутентификация:** JWT (access + refresh)  
- **Миграции:** golang-migrate (`infra/sql/*/`)  
- **Деплой:** Docker Compose (инфраструктура), Kubernetes + Kustomize (сервисы)

---

## 2. Реализованный функционал

### Сервисы

| Сервис | Порт | Назначение |
|--------|------|------------|
| **api-gateway** | 8080 | Прокси, JWT, rate limit, трейсинг, health. |
| **auth-service** | 8081 | Регистрация, логин, refresh, GET /me. |
| **catalog-service** | 8082 | CRUD товаров, пагинация, outbox → Kafka. |
| **inventory-service** | 8083 | Остатки, adjust, резервы, идемпотентность. |
| **orders-service** | 8084 | Заказы, outbox, потребление событий inventory/payments. |
| **payments-service** | 8085 | Эмулятор: authorize, capture, refund, void; outbox → Kafka. |
| **notification-service** | 8086 | События из Kafka, webhook, метрики. |
| **reporting-service** | 8087 | Read-model, отчёты по заказам и продажам. |

### Инфраструктура

- **PostgreSQL** — порт **5433** на хосте при запуске через `task infra:up` (в контейнере 5432).  
- **Kafka** — 9092.  
- **Redis** — rate limiting.  
- **Prometheus, Grafana, Jaeger, OTEL Collector, Kafka Exporter** — см. `README.md`.

### Документация

- **README.md** — обзор, быстрый старт, структура, порты.  
- **docs/QUICK_START.md** — запуск инфраструктуры и сервисов.  
- **docs/API_USAGE_GUIDE.md** — использование API через gateway.  
- **docs/openapi/** — OpenAPI по сервисам и **api-gateway.yaml** (агрегат внешнего API).  
- **docs/EVENT_CONTRACTS.md** — контракты событий Kafka.  
- **CI:** `.github/workflows/ci.yml` — линт, тесты, сборка, интеграционные тесты (testcontainers).

---

## 3. Направления развития

- **Сага заказов:** расширить описание компенсирующих шагов при отказе оплаты или остатков.  
- **Интеграционные тесты:** единый подход к прогону с Postgres/Kafka в CI (testcontainers уже используются для части пакетов).  
- **Секреты в production:** автоматизация через External Secrets / Vault / Sealed Secrets вместо ручного `kubectl create secret` там, где это требуется политикой заказчика.  
- **Деплой:** отдельный pipeline или GitOps (Argo CD / Flux) при необходимости непрерывной доставки; текущий CI собирает артефакты.

---

## 4. Развёртывание

### Локально

1. **Требования:** Go 1.24 (см. `go.mod`), Docker и Docker Compose, Task, golang-migrate, golangci-lint.  
2. **Инфраструктура:**
   ```bash
   task infra:up
   task infra:schemas:init
   task migrate:up
   ```
3. **Сервисы:** `task all:run` (логи в `logs/`), остановка: `task all:stop`.  
4. **Makefile:** `make migrate-up` использует порт **5433** для Postgres (как в Compose).  
5. **Проверка:** `curl http://localhost:8080/health`; сценарии — **docs/QUICK_START.md**, **docs/API_USAGE_GUIDE.md**.

### Kubernetes

1. Секреты и зависимости: **deploy/k8s/README.md**, **deploy/k8s/base/secrets-example.yaml**.  
2. Применение:
   ```bash
   kubectl apply -k deploy/k8s/overlays/development
   kubectl apply -k deploy/k8s/overlays/production
   ```
3. В **base** описаны все 8 сервисов и gateway.

---

## 5. Краткая сводка

| Аспект | Состояние |
|--------|-----------|
| **Архитектура** | Микросервисы, gateway, Kafka, outbox, observability, идемпотентность, retry/circuit breaker. |
| **Функционал** | Auth, каталог, склад, заказы, платежи (эмулятор), уведомления, отчёты. |
| **Локальный запуск** | `task infra:up` → `task infra:schemas:init` → `task migrate:up` → `task all:run`. |
| **Прод** | Kustomize overlays; секреты и внешние Postgres/Kafka/Redis настраиваются под среду заказчика. |

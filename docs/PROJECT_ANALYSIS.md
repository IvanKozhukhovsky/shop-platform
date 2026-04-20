# Анализ проекта Shop Platform

Полный разбор репозитория: особенности, функционал, развёртывание и исправленные ошибки.

---

## 1. Особенности проекта

### Архитектура

**Shop Platform** — это **микросервисная e-commerce платформа** на **Go 1.24**, предназначенная для автономной работы команд над отдельными доменами.

**Ключевые особенности:**

| Особенность | Описание |
|-------------|----------|
| **Микросервисы** | 8 сервисов: api-gateway, auth, catalog, inventory, orders, payments, notification, reporting. Каждый со своей схемой БД в общем PostgreSQL. |
| **Единая точка входа** | API Gateway (порт 8080) — маршрутизация, JWT-валидация, rate limiting, проксирование на бэкенд-сервисы. |
| **Асинхронная коммуникация** | Kafka для событий между сервисами (orders, inventory, payments, catalog, notifications). |
| **Transactional Outbox** | Каталог, заказы и платежи пишут события в outbox-таблицы в той же транзакции, что и бизнес-данные; отдельный процесс публикует их в Kafka — гарантия доставки без 2PC. |
| **Observability** | Prometheus + Grafana (метрики), Jaeger (трейсы), OpenTelemetry Collector. Метрики по каждому сервису (запросы, задержки, ошибки). |
| **Устойчивость** | Общие пакеты: retry с backoff, circuit breaker, idempotency (в т.ч. для операций с остатками). |
| **Идемпотентность** | Поддержка заголовка `Idempotency-Key` для критичных операций (например, пополнение склада). |

### Стек

- **Язык:** Go 1.24
- **БД:** PostgreSQL 16 (одна БД, отдельные схемы: auth, catalog, inventory, orders, payments, notifications, reporting)
- **Очереди:** Apache Kafka (Confluent)
- **Кэш/лимиты:** Redis (go-redis)
- **HTTP:** Chi router, CORS
- **Аутентификация:** JWT (access + refresh)
- **Миграции:** golang-migrate (файлы в `infra/sql/*/`)
- **Деплой:** Docker, Docker Compose (инфраструктура), Kubernetes + Kustomize (сервисы)

---

## 2. Реализованный функционал

### Сервисы и возможности

| Сервис | Порт | Реализовано |
|--------|------|-------------|
| **api-gateway** | 8080 | Прокси на все сервисы, проверка JWT, rate limit по IP, трейсинг, health. |
| **auth-service** | 8081 | Регистрация, логин, refresh token, GET /me; хранение пользователей и refresh-токенов в БД. |
| **catalog-service** | 8082 | CRUD товаров, список с пагинацией; outbox для событий в Kafka. |
| **inventory-service** | 8083 | Остатки по product_id, adjust (пополнение/списание), резервирование/освобождение; идемпотентность по ключу. |
| **orders-service** | 8084 | Создание заказа (расчёт суммы через catalog), отмена; outbox; потребление событий оплаты для смены статуса. |
| **payments-service** | 8085 | Эмулятор: authorize, capture, refund; outbox; события в Kafka. |
| **notification-service** | 8086 | Обработка событий из Kafka (заказы, платежи и т.д.), запись в БД, метрики. |
| **reporting-service** | 8087 | Read-model: отчёты по заказам/продажам; потребление событий из Kafka, агрегация. |

### Инфраструктура

- **PostgreSQL** — один инстанс, порт 5433 снаружи (внутри контейнера 5432).
- **Kafka + Zookeeper** — топики создаются автоматически.
- **Redis** — для rate limiting и возможного кэша.
- **Prometheus** — сбор метрик с сервисов и Kafka Exporter.
- **Grafana** — дашборды (в т.ч. shop-platform), provisioning.
- **Jaeger** — приём трейсов (в т.ч. OTLP).
- **OpenTelemetry Collector** — приём OTLP, экспорт в Jaeger/Prometheus.
- **Kafka Exporter** — метрики consumer lag и т.п.

### Документация и качество

- **README.md** — обзор, быстрый старт, структура, порты, события Kafka.
- **docs/QUICK_START.md** — пошаговый запуск инфраструктуры и сервисов.
- **docs/API_USAGE_GUIDE.md** — полное описание API (auth, catalog, inventory, orders, payments, reporting).
- **docs/** — гайды по Kafka consumer lag, OpenTelemetry, Prometheus.
- **OpenAPI** — спецификации в `docs/openapi/` (auth, catalog, inventory, orders, payments, notification, reporting, **api-gateway**).
- **CI (GitHub Actions)** — линт (golangci-lint), unit-тесты, сборка бинарников и Docker-образов, публикация в GHCR.

---

## 3. Функционал, который стоит доработать

### Критичное / важное

1. **Kubernetes** — **выполнено.**  
   - В **base** добавлены deployment и service для **inventory-service**, **payments-service**, **notification-service**, **reporting-service**, **api-gateway**.  
   - Все сервисы подключены в `deploy/k8s/base/kustomization.yaml`.  
   - В overlays **development** и **production** заданы replicas для всех восьми сервисов; в production добавлены патчи ресурсов в `deployment-patch.yaml`.  
   - В `secrets-example.yaml` добавлены примеры секретов для новых сервисов (в т.ч. api-gateway-secrets с jwt-secret).

2. **Версия Go в CI** — **выполнено.**  
   - В **.github/workflows/ci.yml** во всех job (lint, test, build) выставлено `go-version: '1.24'` в соответствии с go.mod.

3. **QUICK_START и Taskfile** — **выполнено.**  
   - В Taskfile раскомментированы и доступны задачи `svc:auth:run`, `svc:catalog:run`, `svc:inventory:run`, `svc:orders:run`, `svc:payments:run`, `svc:notify:run`, `svc:reporting:run`, `svc:gateway:run`.  
   - В docs/QUICK_START.md обновлён раздел «Запуск сервисов»: указаны корректные имена задач и добавлено пояснение про `task all:run` / `task all:stop`.

4. **Миграции при первом запуске** — **выполнено.**  
   - В docs/QUICK_START.md после шага `task infra:up` добавлен блок «Важно»: явно указано, что нужно выполнить `task infra:schemas:init` и `task migrate:up`, и что без этого сервисы не подключатся к БД.

### Желательное

5. **Сага заказов**  
   - Orders создаёт заказ и публикует событие; оплата и инвентарь обрабатываются асинхронно. Полноценная сага с компенсирующими шагами при отказе оплаты/остатков не раскрыта.  
   - **Доработка:** формализовать сценарии отмены/возврата и компенсирующие действия (возврат резерва, отмена платежа).

6. **Интеграционные тесты**  
   - Есть теги `integration` (например, в auth). Запуск интеграционных тестов (с БД/Kafka) не унифицирован в CI.  
   - **Доработка:** вынести в отдельный job с зависимостями (Postgres, Kafka) или использовать testcontainers.

7. **Kustomize overlays** — **выполнено.**  
   - В overlays используется `resources: - ../../base` вместо устаревшего `bases`.

8. **Секреты в проде**  
   - В k8s README описан ручной `kubectl create secret`; нет Helm/Argo/внешнего хранилища секретов.  
   - **Доработка:** описать использование External Secrets / Sealed Secrets / Vault или явно оставить как ручной шаг.

---

## 4. Развёртывание

### Локально

1. **Требования:** Go 1.21+ (рекомендуется 1.24 по go.mod), Docker и Docker Compose, Task (taskfile.dev), golang-migrate, golangci-lint.

2. **Инфраструктура:**
   ```bash
   task infra:up
   task infra:schemas:init   # создать схемы БД
   task migrate:up          # применить все миграции
   ```

3. **Сервисы (все сразу в фоне):**
   ```bash
   task all:run
   ```
   Логи — в каталоге `logs/`. Остановка: `task all:stop`.

4. **Альтернатива (Makefile):**
   ```bash
   make migrate-up   # миграции (подключение к localhost:5433, как в Docker Compose)
   make build        # сборка бинарников в bin/
   ```
   В Makefile для миграций используется порт 5433, согласованный с task infra:up.

5. **Проверка:**  
   - Health: `curl http://localhost:8080/health` (gateway).  
   - Сценарий: регистрация → логин → создание товара → пополнение склада → создание заказа (см. docs/QUICK_START.md и docs/API_USAGE_GUIDE.md).

### Прод (Kubernetes)

1. **Подготовка:**  
   - Создать секреты (БД, JWT и т.д.), см. `deploy/k8s/README.md` и `deploy/k8s/base/secrets-example.yaml`.  
   - В кластере должны быть доступны PostgreSQL, Kafka, Redis (вне кластера или отдельные деплойменты).

2. **Применение манифестов:**
   ```bash
   # разработка
   kubectl apply -k deploy/k8s/overlays/development

   # прод
   kubectl apply -k deploy/k8s/overlays/production
   ```

3. **Сервисы в base:** в base описаны все 8 сервисов (auth, catalog, inventory, orders, payments, notification, reporting, api-gateway); секреты — см. deploy/k8s/base/secrets-example.yaml.

4. **CI:** шаг `deploy` в `.github/workflows/ci.yml` при push в `main` только эмулирует деплой (`echo "Deployment step would run here"`). Реальный деплой (kubectl/Helm/Argo) нужно настроить отдельно.

---

## 5. Ошибки и исправления

### Исправлено в репозитории

**Падение тестов в `internal/catalog`**

- **Симптом:** при запуске `go test -short ./...` тесты пакета `catalog` падали с паникой:  
  `duplicate metrics collector registration attempted`.
- **Причина:** в каждом тесте вызывался `setupTestHandler(t)`, который вызывал `NewMetrics()`. Метрики регистрировались в глобальном реестре Prometheus; при повторном вызове регистрация дублировалась и prometheus паниковал.
- **Исправление:** в `internal/catalog/handler_test.go` введены общие переменные `testMetricsOnce` и `testMetrics`; в `setupTestHandler` метрики создаются один раз через `sync.Once`, дальше используется один и тот же экземпляр. Тесты проходят: `go test -short ./internal/catalog/...` — OK.

### Рекомендуемые правки

1. **CI — версия Go** — **выполнено:** в CI используется `go-version: '1.24'`.
2. **Kustomize (bases → resources)** — **выполнено:** в overlays используется `resources: - ../../base`.
3. **Makefile** — **выполнено:** в целях `migrate-up` и `migrate-down` используется порт 5433 для согласования с Docker Compose (task infra:up).

---

## 6. Краткая сводка

| Аспект | Состояние |
|--------|-----------|
| **Особенности** | Микросервисы, API Gateway, Kafka, Outbox, Observability, идемпотентность, retry/circuit breaker. |
| **Функционал** | Auth, каталог, склад, заказы, платежи (эмулятор), уведомления, отчёты — реализованы и описаны в API. |
| **Доработки** | K8s для всех сервисов и gateway, версия Go в CI, выравнивание QUICK_START и Taskfile, Kustomize `resources`, при необходимости — сага и интеграционные тесты. |
| **Локальный запуск** | `task infra:up` → `task infra:schemas:init` → `task migrate:up` → `task all:run`. |
| **Прод** | `kubectl apply -k deploy/k8s/overlays/production` после настройки секретов и инфраструктуры; в base описаны все 8 сервисов. |
| **Ошибки** | Падение тестов catalog из-за повторной регистрации метрик — исправлено; остальное — рекомендации по CI, Kustomize и портам.

# Настройка Prometheus для мониторинга сервисов

## Текущая конфигурация

Prometheus запрашивает `/metrics` у сервисов через `host.docker.internal` каждые 5 секунд. Имена заданий и порты заданы в [prometheus.yml](../deploy/compose/prometheus/prometheus.yml). Правила для платежей вычисляются каждые 15 секунд.

### Проверка таргетов

1. Откройте [таргеты Prometheus](http://localhost:9090/targets).
2. Проверьте, что запущенные сервисы имеют состояние **UP**. У каждого сервиса свой `job`, например `payments-service` и `orders-service`.

### Запуск сервисов для мониторинга

Текущая конфигурация рассчитана на запуск сервисов на хосте.

```bash
# Запустить все сервисы
task all:run

# Проверить что метрики доступны
curl http://localhost:8081/metrics  # auth-service
curl http://localhost:8082/metrics  # catalog-service
curl http://localhost:8083/metrics  # inventory-service
curl http://localhost:8084/metrics  # orders-service
curl http://localhost:8085/metrics  # payments-service
curl http://localhost:8086/metrics  # notification-service
curl http://localhost:8087/metrics  # reporting-service
curl http://localhost:8080/metrics  # api-gateway
```

### Экспортируемые метрики

#### Общие HTTP метрики из common/middleware.go
- `http_requests_total{method, route, status}` - счетчик HTTP запросов
- `http_request_duration_seconds_bucket{method, route, le}` - гистограмма длительности запросов

#### Метрики сервисов
- **auth-service**: `auth_logins_total`, `auth_failed_logins_total`, `auth_request_duration_seconds`
- **catalog-service**: `catalog_requests_total`, `db_query_duration_seconds`
- **orders-service**: `orders_created_total`, `orders_confirmed_total`, `orders_request_duration_seconds`
- **payments-service**: специфичные метрики платежей
- **inventory-service**: метрики склада
- **notification-service**: `notification_total`, `notification_sent_total`, `notification_failed_total`
- **reporting-service**: метрики отчетов

## Платежи и доставка событий

Payments каждые 30 секунд читает единый снимок очередей из PostgreSQL, независимо от опроса провайдера и запросов Prometheus. Возраст считается от создания записи. Пустая очередь даёт ноль. Если запрос не удался за 5 секунд, остаются предыдущие значения и время последнего успешного обновления. Для общей БД правила берут максимум возраста среди реплик.

| Метрика | Когда срабатывает правило | Что проверять |
|---|---|---|
| `payments_oldest_unfinished_operation_seconds{state="unresolved"}` | Свыше 5 мин в течение минуты. С 23 ч сразу критический сигнал | При `response_status=0` исход POST неизвестен. После 23 ч автоматические повторы прекращаются. Сверьте результат с провайдером перед любым повтором. |
| `payments_oldest_unfinished_operation_seconds{state="pending"}` | Свыше 30 мин в течение минуты | Проверьте подтверждение покупателем, вебхуки и опрос провайдера. Считаются только текущие 202 в состояниях `processing`, `requires_action`, `refund_pending`. Для v2 используется `last_operation_id`, для v1 берётся последняя 202 по платежу. |
| `payments_oldest_unpublished_event_seconds` | Свыше 2 мин в течение минуты, критический | Проверьте воркер outbox и доступ к Kafka. `processed_at IS NULL` означает отсутствие локальной отметки о публикации. Сверьте доставку перед повторной отправкой. |
| `payments_reconciliation_metrics_last_success_timestamp_seconds` | Снимок хотя бы одной реплики старше 2 мин в течение минуты | Проверьте БД и воркер сверки. До первого успешного снимка значение равно нулю. |
| `payments_webhook_signature_errors_total` | Прирост за 5 мин не меньше 5 | Проверьте время сервера, секрет для адреса вебхука и сохранность исходных байтов запроса. Ошибки чтения тела и разбора JSON не увеличивают этот счётчик. |
| `payments_reconciliation_discrepancies_total{reason}` | Любой прирост за 5 мин | Проверьте отчёт поддержки для нужного приложения и магазина. Счётчик отражает наблюдения, включая повторные проверки одного платежа. |
| `kafka_dlq_messages_total` | Любой прирост за 5 мин | Сообщение опубликовано в [DLQ](EVENT_CONTRACTS.md#повторная-доставка-и-dlq) с подтверждением брокера. Найдите причину ошибки потребителя до повторной доставки. |
| `kafka_dlq_delivery_errors_total` | Любой прирост за 5 мин, критический | Проверьте доступность брокера, наличие темы DLQ и права записи. До успешной публикации потребитель не отмечает сообщение обработанным. |

Значения `reason` ограничены списком `mismatch`, `unknown`, `unavailable`, `overdue`, `missing_event`. Неизвестная причина преобразуется в `unknown`. Возраст и счётчики агрегированы по всем магазинам. Платёжные идентификаторы, ключи, тело вебхука и имена тем в эти метрики не попадают. Исходные метрики отдельного `kafka-exporter` могут содержать имена тем и групп, поэтому ограничьте доступ к нему и Prometheus. Сигнал о высоком отставании потребителей показывает максимум по разделам без имён тем и групп.

### Проверка без отправки уведомлений

Из корня проекта запустите проверку конфигурации и [сценариев правил](../deploy/compose/prometheus/payments.test.yml). Для автономной проверки нужен локальный образ `prom/prometheus:v2.48.0`.

```bash
run_promtool() {
  docker run --rm --pull=never --network=none --entrypoint=/bin/promtool \
    -v "$PWD/deploy/compose/prometheus:/etc/prometheus:ro" -w /etc/prometheus \
    prom/prometheus:v2.48.0 "$@"
}
run_promtool check config prometheus.yml
run_promtool test rules payments.test.yml
```

### Alertmanager и правила алертов

- После `task infra:up` проверьте состояние правил в [Prometheus](http://localhost:9090/alerts) и [Alertmanager](http://localhost:9093).
- В [правилах платежей](../deploy/compose/prometheus/rules/payments.yml) заданы начальные пороги. Перед запуском в production согласуйте их со сроками обработки каждого способа оплаты. [Общие правила](../deploy/compose/prometheus/rules/shop-platform-alerts.yml) отслеживают 5xx, p99 gateway, отставание Kafka и доступность сервисов.
- По умолчанию [Alertmanager](../deploy/compose/alertmanager/alertmanager.yml) работает без внешних получателей.

### Grafana дашборды

Дашборды для Docker лежат в `deploy/compose/grafana/dashboards/`, включая **Shop Platform — Observability & SLO**.

Для фильтрации доступны следующие метки.
- `job` - имя сервиса
- `method` - HTTP метод
- `status` - HTTP статус код (числовой: "200", "404", "500")
- `route` или `endpoint` - путь запроса

### Troubleshooting

1. **"No data" в Grafana**:
   - Убедитесь что сервисы запущены: `task all:run`
   - Проверьте таргеты в Prometheus: http://localhost:9090/targets
   - Проверьте доступность метрик: `curl http://localhost:8082/metrics`

2. **Таргеты DOWN в Prometheus**:
   - Проверьте что сервисы запущены на хосте
   - Проверьте что порты доступны: `netstat -tuln | grep 808`
   - Проверьте логи Prometheus: `docker logs shop-prometheus`

3. **Метрики не соответствуют ожидаемым**:
   - Проверьте формат метрик: `curl http://localhost:8082/metrics | grep http_requests`
   - Убедитесь что используется числовой статус код ("200", а не "OK")


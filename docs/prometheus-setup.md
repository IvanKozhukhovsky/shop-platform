# Настройка Prometheus для мониторинга сервисов

## Текущая конфигурация

Prometheus настроен для скрапа метрик со всех сервисов через `host.docker.internal`.

### Проверка таргетов

1. Откройте Prometheus UI: http://localhost:9090/targets
2. Все таргеты в джобе `shop-services` должны быть **UP** когда сервисы запущены

### Запуск сервисов для мониторинга

Сервисы должны быть запущены на хосте (не в Docker) для работы с текущей конфигурацией:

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

Сервисы экспортируют следующие метрики:

#### Общие HTTP метрики (из common/middleware.go):
- `http_requests_total{method, route, status}` - счетчик HTTP запросов
- `http_request_duration_seconds_bucket{method, route, le}` - гистограмма длительности запросов

#### Специфичные метрики сервисов:
- **auth-service**: `auth_logins_total`, `auth_failed_logins_total`, `auth_request_duration_seconds`
- **catalog-service**: `catalog_requests_total`, `db_query_duration_seconds`
- **orders-service**: `orders_created_total`, `orders_confirmed_total`, `orders_request_duration_seconds`
- **payments-service**: специфичные метрики платежей
- **inventory-service**: метрики склада
- **notification-service**: `notification_total`, `notification_sent_total`, `notification_failed_total`
- **reporting-service**: метрики отчетов

### Alertmanager и правила алертов

- Контейнер **Alertmanager** слушает `http://localhost:9093` (при `task infra:up`).
- Правила записи и алерты: `deploy/compose/prometheus/rules/shop-platform-alerts.yml` (5xx rate, p99 gateway, Kafka consumer lag, `up`).
- Конфиг Alertmanager: `deploy/compose/alertmanager/alertmanager.yml` — добавьте `slack_configs` / `email_configs` для уведомлений.

### Grafana дашборды

Дашборды в Docker: `deploy/compose/grafana/dashboards/` (в т.ч. **Shop Platform — Observability & SLO**). Корневые копии: `shop-platform-grafana-dashboard.json`.

Дашборды ожидают метрики с labels:
- `job` - имя джобы (должно быть `shop-services`)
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


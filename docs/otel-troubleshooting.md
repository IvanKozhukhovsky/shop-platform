# Диагностика проблем с OTEL трейсингом

## Проблема: панель "OTEL exporter: sent metric points" пуста

### Возможные причины:

1. **Сервисы запущены со старым кодом** (до добавления OTEL)
2. **Сервисы не могут подключиться к OTEL Collector** (порт 4317 недоступен)
3. **Неправильная метрика в дашборде** - для трейсов нужна `otelcol_exporter_sent_spans`, а не `otelcol_exporter_sent_metric_points`

## Методы проверки

### 1. Проверка доступности метрик OTEL Collector

```bash
# Проверить все метрики OTEL Collector
curl http://localhost:8888/metrics | grep "^otelcol"

# Проверить метрики экспорта трейсов
curl http://localhost:8888/metrics | grep "otelcol_exporter_sent_spans"

# Проверить метрики получения трейсов
curl http://localhost:8888/metrics | grep "otelcol_receiver_accepted_spans"
```

### 2. Проверка статуса таргета в Prometheus

Откройте http://localhost:9090/targets и проверьте:
- Статус таргета `otel-collector` должен быть **UP**
- Не должно быть ошибок в колонке "Last Error"

### 3. Проверка метрик в Prometheus напрямую

Откройте http://localhost:9090/graph и выполните запросы:

```promql
# Проверка отправленных спанов
otelcol_exporter_sent_spans_total{job="otel-collector"}

# Проверка rate отправки спанов
sum by (exporter) (rate(otelcol_exporter_sent_spans_total{job="otel-collector"}[1m]))

# Проверка принятых спанов receiver'ом
otelcol_receiver_accepted_spans_total{job="otel-collector"}

# Проверка rate принятия спанов
sum(rate(otelcol_receiver_accepted_spans_total{job="otel-collector"}[1m]))
```

### 4. Проверка логов OTEL Collector

```bash
# Проверить логи на наличие ошибок
docker logs shop-otel-collector --tail 100 | grep -i error

# Проверить, получает ли Collector трейсы
docker logs shop-otel-collector --tail 100 | grep -i "span\|trace"
```

### 5. Проверка подключения сервисов к OTEL Collector

```bash
# Проверить, что порт 4317 доступен
nc -zv localhost 4317

# Проверить логи сервиса на ошибки OTEL
# (замените auth-service на нужный сервис)
ps aux | grep auth-service | grep -v grep
# Или проверьте логи через task (если есть такая команда)
```

### 6. Тест отправки трейса

```bash
# Сделать HTTP запрос к сервису
curl http://localhost:8081/health

# Подождать 5-10 секунд и проверить метрики
curl http://localhost:8888/metrics | grep "otelcol_exporter_sent_spans"
```

### 7. Проверка, что сервисы используют новый код

```bash
# Проверить, что сервисы перезапущены после изменений
# Остановить все сервисы
task all:stop

# Перезапустить все сервисы
task all:run

# Проверить, что они запустились
ps aux | grep -E "auth-service|catalog-service" | grep -v grep
```

## Исправление дашборда

В дашборде Grafana для панели "OTEL exporter: sent metric points" нужно использовать:

**Для трейсов (spans):**
```promql
sum by (exporter) (rate(otelcol_exporter_sent_spans_total{job="otel-collector"}[1m]))
```

**Для метрик (если они есть):**
```promql
sum by (exporter) (rate(otelcol_exporter_sent_metric_points_total{job="otel-collector"}[1m]))
```

**Универсальный запрос (трейсы + метрики):**
```promql
sum by (exporter) (rate(otelcol_exporter_sent_spans_total{job="otel-collector"}[1m])) or
sum by (exporter) (rate(otelcol_exporter_sent_metric_points_total{job="otel-collector"}[1m]))
```

## Типичные проблемы и решения

### Проблема: Метрики не появляются после перезапуска

**Решение:**
1. Убедитесь, что сервисы перезапущены: `task all:stop && task all:run`
2. Проверьте, что OTEL Collector запущен: `docker ps | grep otel-collector`
3. Сделайте несколько HTTP запросов к сервисам для генерации трейсов
4. Подождите 10-15 секунд для обработки батчей

### Проблема: Сервисы не могут подключиться к OTEL Collector

**Решение:**
1. Проверьте, что OTEL Collector слушает на порту 4317: `netstat -tuln | grep 4317`
2. Проверьте логи сервиса на ошибки подключения
3. Убедитесь, что используется правильный endpoint: `localhost:4317` (не `http://localhost:4317`)

### Проблема: Метрики есть, но панель показывает "No data"

**Решение:**
1. Проверьте правильность запроса в дашборде
2. Убедитесь, что используется правильное имя метрики (`otelcol_exporter_sent_spans_total`, а не `otelcol_exporter_sent_metric_points`)
3. Проверьте временной диапазон в Grafana (должен быть достаточно широким)


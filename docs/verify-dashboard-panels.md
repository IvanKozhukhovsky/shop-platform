# Проверка панелей Grafana

## Панель "OTEL exporter: sent metric points"

### Быстрая проверка

1. **Запустите скрипт генерации трейсов:**
   ```bash
   ./scripts/test-otel-traces.sh
   ```
   
   Скрипт покажет:
   - Текущее значение метрики
   - Количество отправленных запросов
   - Новое значение метрики
   - Разницу (должна быть > 0)

2. **Проверьте в Grafana:**
   - Откройте дашборд
   - Панель "OTEL exporter: sent metric points" должна показывать график с данными
   - Значение должно быть > 0 (обычно 0.1-5 spans/sec при активной работе)

3. **Проверка в Prometheus:**
   ```bash
   # Откройте в браузере:
   http://localhost:9090/graph?g0.expr=sum%20by%20(exporter)%20(rate(otelcol_exporter_sent_spans%7Bjob%3D%22otel-collector%22%7D%5B1m%5D))
   ```
   
   Или через curl:
   ```bash
   curl -s "http://localhost:9090/api/v1/query?query=sum(rate(otelcol_exporter_sent_spans{job=\"otel-collector\"}[1m]))" | jq '.data.result[0].value[1]'
   ```

### Ручная генерация трейсов

```bash
# Отправьте несколько HTTP запросов к сервисам
for i in {1..20}; do
  curl -s http://localhost:8081/health > /dev/null
  curl -s http://localhost:8082/health > /dev/null
  curl -s http://localhost:8080/health > /dev/null
  sleep 0.2
done

# Подождите 5-10 секунд для обработки батчей
sleep 10

# Проверьте метрику
curl -s http://localhost:8888/metrics | grep "^otelcol_exporter_sent_spans{"
```

---

## Панель "Kafka consumer lag (if exporter present)"

### Проблема

Эта панель покажет данные только если:
1. В Kafka топиках есть сообщения
2. Consumer groups подписаны на топики
3. Consumers начали обрабатывать сообщения (появились коммиты оффсетов)

### Проверка текущего состояния

```bash
./scripts/test-kafka-lag.sh
```

### Генерация данных для проверки

#### Вариант 1: Создание заказа через API (рекомендуется)

1. **Получите JWT токен:**
   ```bash
   # Создайте пользователя (если еще нет)
   curl -X POST http://localhost:8081/auth/register \
     -H "Content-Type: application/json" \
     -d '{
       "email": "test@example.com",
       "password": "password123",
       "name": "Test User"
     }'
   
   # Войдите и получите токен
   TOKEN=$(curl -s -X POST http://localhost:8081/auth/login \
     -H "Content-Type: application/json" \
     -d '{
       "email": "test@example.com",
       "password": "password123"
     }' | jq -r '.access_token')
   
   echo "Token: $TOKEN"
   ```

2. **Создайте заказ:**
   ```bash
   curl -X POST http://localhost:8080/api/v1/orders \
     -H "Content-Type: application/json" \
     -H "Authorization: Bearer $TOKEN" \
     -d '{
       "items": [
         {
           "product_id": "550e8400-e29b-41d4-a716-446655440000",
           "quantity": 2
         }
       ]
     }'
   ```

3. **Подождите 10-15 секунд** и проверьте метрики:
   ```bash
   curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{"
   ```

#### Вариант 2: Прямая отправка сообщения в Kafka

```bash
# Установите kafka-console-producer (если есть)
# Или используйте Docker:
docker exec -it shop-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic orders.events

# В интерактивном режиме введите JSON события:
# {"event_type":"order.created","aggregate_id":"test-123","data":{}}
```

#### Вариант 3: Использование kafkacat/kcat

```bash
# Установите kafkacat: sudo apt install kafkacat
echo '{"event_type":"order.created","aggregate_id":"test-123","data":{}}' | \
  kafkacat -b localhost:9092 -t orders.events -P
```

### Проверка метрик

1. **Проверьте consumer groups:**
   ```bash
   curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{" | head -10
   ```

2. **Проверка в Prometheus:**
   ```bash
   # Откройте в браузере:
   http://localhost:9090/graph?g0.expr=sum%20by%20(consumergroup%2C%20topic)%20(kafka_consumergroup_lag%7Bjob%3D%22kafka-exporter%22%7D)
   ```

3. **Проверка в Grafana:**
   - Откройте дашборд
   - Панель "Kafka consumer lag" должна показывать данные
   - Если нет данных, панель покажет линию на 0 (благодаря `or on() vector(0)`)

### Ожидаемые consumer groups

После создания заказа должны появиться:
- `notification-service` → `orders.events`
- `reporting-service` → `orders.events`, `payments.events`
- `inventory-service` → `orders.events`
- `orders-service` → `inventory.events`, `payments.events`

---

## Комплексная проверка

Запустите скрипт для генерации всех тестовых данных:

```bash
./scripts/generate-test-data.sh
```

Этот скрипт:
1. Генерирует OTEL трейсы
2. Проверяет доступность Kafka
3. Показывает текущие метрики
4. Дает инструкции для создания Kafka событий

---

## Troubleshooting

### OTEL панель пуста

1. Проверьте, что сервисы перезапущены: `task all:stop && task all:run`
2. Проверьте метрику напрямую: `curl http://localhost:8888/metrics | grep otelcol_exporter_sent_spans`
3. Проверьте запрос в дашборде (должен быть без `_total`)

### Kafka lag панель пуста

1. Убедитесь, что kafka-exporter запущен: `docker ps | grep kafka-exporter`
2. Проверьте метрики: `curl http://localhost:9308/metrics | grep consumergroup`
3. Создайте события в топиках (см. выше)
4. Убедитесь, что consumer services запущены и подписаны на топики


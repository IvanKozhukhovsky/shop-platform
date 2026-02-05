# Руководство по проверке Kafka Consumer Lag

## Как это работает

### Consumer Groups (уже созданы автоматически)

Consumer groups создаются автоматически при запуске сервисов:

| Сервис | Consumer Group ID | Топики |
|--------|------------------|--------|
| `notification-service` | `notification-service` | `orders.events` |
| `inventory-service` | `inventory-service` | `orders.events` |
| `orders-service` | `orders-service` | `inventory.events`, `payments.events` |
| `reporting-service` | `reporting-service` | `orders.events`, `payments.events` |

**Важно:** Consumer groups создаются автоматически при первом подключении consumer'а к топику. Вам не нужно создавать их вручную.

### Что такое Consumer Lag?

**Consumer Lag** = количество непрочитанных сообщений в топике для конкретной consumer group.

- **Lag = 0** → все сообщения обработаны
- **Lag > 0** → есть непрочитанные сообщения (consumer отстает)
- **Lag отсутствует** → либо нет сообщений в топике, либо consumer group еще не коммитила оффсеты

### Почему панель пуста?

Панель "Kafka consumer lag" пуста, потому что:
1. В топиках нет сообщений (все `current_offset = 0`)
2. Consumer groups не коммитили оффсеты (нет обработки сообщений)

---

## Способы создания тестовых событий

### Способ 1: Автоматический скрипт (рекомендуется)

```bash
./scripts/create-kafka-events.sh
```

Скрипт:
- Проверяет доступность Kafka
- Показывает существующие consumer groups
- Создает тестовые события во всех топиках
- Проверяет lag после обработки

### Способ 2: Создание заказа через API

Это создаст реальные события в `orders.events`:

```bash
# 1. Получите JWT токен
TOKEN=$(curl -s -X POST http://localhost:8081/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "test@example.com",
    "password": "password123"
  }' | jq -r '.access_token')

# 2. Создайте заказ (это создаст событие order.created в orders.events)
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "items": [
      {
        "product_id": "550e8400-e29b-41d4-a716-446655440000",
        "quantity": 1
      }
    ]
  }'

# 3. Подождите 10-15 секунд
sleep 15

# 4. Проверьте lag
curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{"
```

### Способ 3: Прямая отправка в Kafka через Docker

```bash
# Отправка события в orders.events
docker exec -i shop-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic orders.events

# Затем введите JSON (нажмите Enter после каждой строки):
{
  "event_id": "test-event-123",
  "event_type": "order.created",
  "aggregate_id": "test-order-456",
  "occurred_at": "2024-11-06T12:00:00.000Z",
  "data": {"order_id": "test-order-456", "user_id": "test-user"},
  "trace_id": "",
  "schema_version": 1
}

# Нажмите Ctrl+D для завершения
```

### Способ 4: Использование kafkacat/kcat

```bash
# Установка (если нет)
sudo apt install kafkacat

# Отправка события
echo '{
  "event_id": "test-event-123",
  "event_type": "order.created",
  "aggregate_id": "test-order-456",
  "occurred_at": "2024-11-06T12:00:00.000Z",
  "data": {"order_id": "test-order-456"},
  "trace_id": "",
  "schema_version": 1
}' | kafkacat -b localhost:9092 -t orders.events -P
```

---

## Проверка результатов

### 1. Проверка метрик kafka-exporter

```bash
# Все consumer groups
curl -s http://localhost:9308/metrics | grep "kafka_consumergroup" | head -20

# Только lag
curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{" | head -10
```

### 2. Проверка через Kafka CLI

```bash
# Список всех consumer groups
docker exec shop-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --list

# Детальная информация о конкретной группе
docker exec shop-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group notification-service
```

### 3. Проверка в Prometheus

Откройте: http://localhost:9090/graph

Запросы:
```promql
# Все consumer groups с lag
sum by (consumergroup, topic) (kafka_consumergroup_lag{job="kafka-exporter"})

# Lag для конкретной группы
kafka_consumergroup_lag{job="kafka-exporter", consumergroup="notification-service"}

# Lag по топикам
sum by (topic) (kafka_consumergroup_lag{job="kafka-exporter"})
```

### 4. Проверка в Grafana

После создания событий:
1. Подождите 10-15 секунд для обработки
2. Обновите дашборд (F5)
3. Панель "Kafka consumer lag" должна показать данные

**Если lag = 0:**
- Это нормально! Сообщения уже обработаны
- Панель покажет линию на 0 (благодаря `or on() vector(0)`)

**Если lag > 0:**
- Consumer отстает от producer
- Это может быть нормально при высокой нагрузке

---

## Формат события

Все события должны соответствовать структуре `Event`:

```json
{
  "event_id": "uuid-строка",
  "event_type": "order.created",
  "aggregate_id": "идентификатор агрегата",
  "occurred_at": "2024-11-06T12:00:00.000Z",
  "data": {
    // Любые данные события
  },
  "trace_id": "",
  "schema_version": 1
}
```

### Примеры событий

**order.created:**
```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "order.created",
  "aggregate_id": "order-123",
  "occurred_at": "2024-11-06T12:00:00.000Z",
  "data": {
    "order_id": "order-123",
    "user_id": "user-456",
    "items": [{"product_id": "prod-789", "quantity": 2}],
    "total_amount": 100.0
  },
  "trace_id": "",
  "schema_version": 1
}
```

**payment.completed:**
```json
{
  "event_id": "660e8400-e29b-41d4-a716-446655440001",
  "event_type": "payment.completed",
  "aggregate_id": "payment-123",
  "occurred_at": "2024-11-06T12:00:00.000Z",
  "data": {
    "payment_id": "payment-123",
    "order_id": "order-123",
    "amount": 100.0,
    "status": "completed"
  },
  "trace_id": "",
  "schema_version": 1
}
```

---

## Troubleshooting

### Проблема: Consumer groups не появляются в метриках

**Решение:**
1. Убедитесь, что сервисы запущены: `ps aux | grep -E "notification-service|inventory-service"`
2. Проверьте логи сервисов на ошибки подключения к Kafka
3. Убедитесь, что Kafka доступен: `nc -zv localhost 9092`

### Проблема: Lag всегда 0

**Решение:**
- Это нормально, если все сообщения обработаны
- Создайте больше событий или замедлите обработку (для тестирования)

### Проблема: События не обрабатываются

**Решение:**
1. Проверьте логи consumer'ов: `docker logs shop-kafka --tail 50`
2. Убедитесь, что consumer groups подписаны на правильные топики
3. Проверьте формат события (должен соответствовать структуре `Event`)

---

## Быстрый тест

```bash
# 1. Запустите скрипт создания событий
./scripts/create-kafka-events.sh

# 2. Подождите 15 секунд
sleep 15

# 3. Проверьте lag
curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{" | head -10

# 4. Проверьте в Grafana
# Откройте дашборд и обновите панель "Kafka consumer lag"
```


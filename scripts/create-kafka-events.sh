#!/bin/bash

echo "=== Создание тестовых событий в Kafka ==="
echo ""

# Цвета
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}1. Проверка доступности Kafka${NC}"
if ! nc -zv localhost 9092 2>/dev/null; then
  echo "   ✗ Kafka недоступен на порту 9092"
  exit 1
fi
echo -e "${GREEN}   ✓ Kafka доступен${NC}"
echo ""

echo -e "${BLUE}2. Текущие consumer groups:${NC}"
docker exec shop-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null | while read group; do
  echo "   - $group"
done
echo ""

echo -e "${BLUE}3. Доступные топики:${NC}"
docker exec shop-kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | grep -v "__consumer_offsets" | while read topic; do
  echo "   - $topic"
done
echo ""

echo -e "${YELLOW}4. Создание тестовых событий${NC}"
echo ""

# Функция для создания события в Kafka
create_event() {
  local topic=$1
  local event_type=$2
  local aggregate_id=$3
  local data=$4
  
  # Генерируем UUID для event_id
  local event_id=$(uuidgen 2>/dev/null || cat /proc/sys/kernel/random/uuid 2>/dev/null || echo "$(date +%s)-$(shuf -i 1000-9999 -n 1)")
  
  local event_json=$(cat <<EOF
{
  "event_id": "$event_id",
  "event_type": "$event_type",
  "aggregate_id": "$aggregate_id",
  "occurred_at": "$(date -u +%Y-%m-%dT%H:%M:%S.000Z)",
  "data": $data,
  "trace_id": "",
  "schema_version": 1
}
EOF
)
  
  echo "$event_json" | docker exec -i shop-kafka kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic "$topic" 2>/dev/null
  
  if [ $? -eq 0 ]; then
    echo -e "${GREEN}   ✓ Событие $event_type отправлено в $topic${NC}"
    return 0
  else
    echo -e "   ✗ Ошибка отправки события в $topic"
    return 1
  fi
}

# Создаем тестовые события
echo "   Создание событий в orders.events..."

# Событие order.created
create_event "orders.events" "order.created" "test-order-$(date +%s)" '{
  "order_id": "test-order-123",
  "user_id": "test-user-123",
  "items": [
    {"product_id": "550e8400-e29b-41d4-a716-446655440000", "quantity": 2, "price": 100.0}
  ],
  "total_amount": 200.0
}'

sleep 1

# Событие order.confirmed
create_event "orders.events" "order.confirmed" "test-order-$(date +%s)" '{
  "order_id": "test-order-123",
  "status": "confirmed"
}'

sleep 1

# Событие в payments.events
echo "   Создание событий в payments.events..."
create_event "payments.events" "payment.completed" "test-payment-$(date +%s)" '{
  "payment_id": "test-payment-123",
  "order_id": "test-order-123",
  "amount": 200.0,
  "status": "completed"
}'

sleep 1

# Событие в inventory.events
echo "   Создание событий в inventory.events..."
create_event "inventory.events" "inventory.reserved" "test-inventory-$(date +%s)" '{
  "product_id": "550e8400-e29b-41d4-a716-446655440000",
  "quantity": 2,
  "reservation_id": "test-reservation-123"
}'

echo ""
echo -e "${YELLOW}5. Ожидание обработки событий (10 секунд)...${NC}"
sleep 10
echo ""

echo -e "${BLUE}6. Проверка consumer lag:${NC}"
LAG_METRICS=$(curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{" | head -10)
if [ -n "$LAG_METRICS" ]; then
  echo -e "${GREEN}   ✓ Найдены consumer groups с lag:${NC}"
  echo "$LAG_METRICS" | while read line; do
    echo "   $line"
  done
else
  echo "   ⚠ Consumer groups с lag не найдены"
  echo "   Это может означать, что все сообщения уже обработаны"
fi
echo ""

echo -e "${BLUE}7. Проверка текущих оффсетов:${NC}"
docker exec shop-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null | grep -E "GROUP|orders|payments|inventory" | head -15
echo ""

echo -e "${GREEN}Готово! Проверьте панель в Grafana.${NC}"
echo ""


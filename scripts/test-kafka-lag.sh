#!/bin/bash

echo "=== Тест Kafka consumer lag ==="
echo ""

echo "1. Проверка доступности Kafka:"
if nc -zv localhost 9092 2>/dev/null; then
  echo "   ✓ Kafka доступен на порту 9092"
else
  echo "   ✗ Kafka недоступен"
  exit 1
fi
echo ""

echo "2. Проверка метрик kafka-exporter:"
KAFKA_METRICS=$(curl -s http://localhost:9308/metrics 2>/dev/null)
if [ -z "$KAFKA_METRICS" ]; then
  echo "   ✗ kafka-exporter недоступен на порту 9308"
  exit 1
fi
echo "   ✓ kafka-exporter доступен"
echo ""

echo "3. Текущие consumer groups:"
curl -s http://localhost:9308/metrics | grep "kafka_consumergroup_lag{" | head -10
echo ""

echo "4. Проверка наличия топиков:"
TOPICS=$(curl -s http://localhost:9308/metrics | grep "kafka_topic_partitions{" | awk -F'{' '{print $2}' | awk -F'}' '{print $1}' | sort -u)
if [ -z "$TOPICS" ]; then
  echo "   ⚠ Топики не найдены в метриках"
else
  echo "   Найденные топики:"
  echo "$TOPICS" | while read topic; do
    echo "     - $topic"
  done
fi
echo ""

echo "5. Для генерации lag нужно:"
echo "   a) Создать события в Kafka топиках (например, orders.events)"
echo "   b) Убедиться, что consumer groups подписаны на топики"
echo "   c) Подождать, пока consumers обработают сообщения"
echo ""

echo "6. Проверка consumer groups в Prometheus:"
echo "   Откройте: http://localhost:9090/graph"
echo "   Запрос: sum by (consumergroup, topic) (kafka_consumergroup_lag{job=\"kafka-exporter\"})"
echo ""

echo "7. Создание тестового события в orders.events (если возможно)..."
# Попробуем создать заказ через API, если доступен
if curl -s http://localhost:8084/health > /dev/null 2>&1; then
  echo "   orders-service доступен, можно создать тестовый заказ"
  echo "   (требуется авторизация, поэтому пропускаем автоматический тест)"
else
  echo "   orders-service недоступен"
fi
echo ""

echo "8. Ручная проверка:"
echo "   - Создайте заказ через API (POST /api/v1/orders)"
echo "   - Подождите 10-15 секунд"
echo "   - Проверьте метрики: curl http://localhost:9308/metrics | grep consumergroup_lag"
echo ""


#!/bin/bash

echo "=== Генерация тестовых данных для проверки панелей ==="
echo ""

# Цвета для вывода
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${YELLOW}1. Генерация OTEL трейсов${NC}"
echo "   Отправка HTTP запросов к сервисам..."
for i in {1..30}; do
  curl -s http://localhost:8081/health > /dev/null
  curl -s http://localhost:8082/health > /dev/null
  curl -s http://localhost:8083/health > /dev/null
  curl -s http://localhost:8084/health > /dev/null 2>&1
  curl -s http://localhost:8085/health > /dev/null 2>&1
  curl -s http://localhost:8080/health > /dev/null
  if [ $((i % 10)) -eq 0 ]; then
    echo "   ✓ Отправлено $i батчей запросов"
  fi
  sleep 0.1
done
echo -e "${GREEN}   ✓ Запросы отправлены. Подождите 5-10 секунд для обработки батчей.${NC}"
echo ""

echo -e "${YELLOW}2. Проверка Kafka consumer lag${NC}"
echo "   Для генерации lag нужно создать события в Kafka."
echo "   Проверяю доступность сервисов..."
echo ""

# Проверка доступности orders-service для создания заказа
if curl -s http://localhost:8084/health > /dev/null 2>&1; then
  echo -e "${GREEN}   ✓ orders-service доступен${NC}"
  echo "   Для создания заказа нужна авторизация."
  echo "   Выполните вручную:"
  echo "   1. Получите токен: curl -X POST http://localhost:8081/auth/login -H 'Content-Type: application/json' -d '{\"email\":\"test@example.com\",\"password\":\"password\"}'"
  echo "   2. Создайте заказ с токеном"
else
  echo "   ⚠ orders-service недоступен"
fi
echo ""

echo -e "${YELLOW}3. Проверка метрик через 10 секунд...${NC}"
sleep 10

echo ""
echo "OTEL метрики:"
OTEL_SPANS=$(curl -s http://localhost:8888/metrics | grep "^otelcol_exporter_sent_spans{" | awk '{print $2}')
OTEL_RATE=$(curl -s "http://localhost:9090/api/v1/query?query=sum(rate(otelcol_exporter_sent_spans{job=\"otel-collector\"}[1m]))" 2>/dev/null | jq -r '.data.result[0].value[1] // "N/A"')
echo "   otelcol_exporter_sent_spans: $OTEL_SPANS"
echo "   rate (spans/sec): $OTEL_RATE"
echo ""

echo "Kafka метрики:"
KAFKA_LAG=$(curl -s http://localhost:9308/metrics 2>/dev/null | grep "kafka_consumergroup_lag{" | head -5)
if [ -n "$KAFKA_LAG" ]; then
  echo "   Найдены consumer groups с lag:"
  echo "$KAFKA_LAG" | head -3
else
  echo "   ⚠ Consumer groups с lag не найдены"
  echo "   Это нормально, если нет активных сообщений в топиках"
fi
echo ""

echo -e "${GREEN}Готово! Проверьте панели в Grafana.${NC}"
echo ""


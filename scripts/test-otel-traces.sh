#!/bin/bash

echo "=== Тест генерации OTEL трейсов ==="
echo ""

echo "1. Текущее значение метрики otelcol_exporter_sent_spans:"
CURRENT=$(curl -s http://localhost:8888/metrics | grep "^otelcol_exporter_sent_spans{" | awk '{print $2}')
echo "   Значение: $CURRENT"
echo ""

echo "2. Генерация HTTP запросов к сервисам для создания трейсов..."
for i in {1..20}; do
  curl -s http://localhost:8081/health > /dev/null
  curl -s http://localhost:8082/health > /dev/null
  curl -s http://localhost:8083/health > /dev/null
  curl -s http://localhost:8080/health > /dev/null
  if [ $((i % 5)) -eq 0 ]; then
    echo "   Отправлено $i батчей запросов..."
  fi
  sleep 0.2
done
echo ""

echo "3. Ожидание обработки батчей (5 секунд)..."
sleep 5
echo ""

echo "4. Новое значение метрики otelcol_exporter_sent_spans:"
NEW=$(curl -s http://localhost:8888/metrics | grep "^otelcol_exporter_sent_spans{" | awk '{print $2}')
echo "   Значение: $NEW"
echo ""

if [ -n "$CURRENT" ] && [ -n "$NEW" ]; then
  DIFF=$(echo "$NEW - $CURRENT" | bc)
  echo "5. Разница: +$DIFF spans"
  if [ "$DIFF" -gt 0 ]; then
    echo "   ✓ Трейсы успешно отправляются!"
  else
    echo "   ✗ Трейсы не отправляются"
  fi
else
  echo "5. Не удалось получить значения метрик"
fi
echo ""

echo "6. Проверка rate в Prometheus:"
echo "   Откройте: http://localhost:9090/graph"
echo "   Запрос: sum by (exporter) (rate(otelcol_exporter_sent_spans{job=\"otel-collector\"}[1m]))"
echo "   Должно быть значение > 0"
echo ""


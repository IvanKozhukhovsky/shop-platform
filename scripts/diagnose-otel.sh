#!/bin/bash

echo "=== Диагностика OTEL трейсинга ==="
echo ""

echo "1. Проверка всех метрик OTEL Collector (полный список):"
curl -s http://localhost:8888/metrics | grep "^otelcol" | grep -v "^#" | wc -l
echo ""

echo "2. Поиск метрик, связанных с экспортом:"
curl -s http://localhost:8888/metrics | grep -E "otelcol.*exporter.*sent|otelcol.*exporter.*spans|otelcol.*exporter.*traces" | head -10
echo ""

echo "3. Проверка метрик receiver (получение данных):"
curl -s http://localhost:8888/metrics | grep -E "otelcol.*receiver.*spans|otelcol.*receiver.*received" | head -10
echo ""

echo "4. Проверка, что сервисы запущены и доступны:"
for port in 8080 8081 8082 8083 8084 8085 8086 8087; do
    if curl -s -o /dev/null -w "%{http_code}" http://localhost:$port/health 2>/dev/null | grep -q "200"; then
        echo "  ✓ Порт $port доступен"
    else
        echo "  ✗ Порт $port недоступен"
    fi
done
echo ""

echo "5. Проверка логов OTEL Collector на наличие полученных трейсов:"
docker logs shop-otel-collector 2>&1 | grep -i "span\|trace" | tail -10 || echo "  Нет упоминаний spans/traces в логах"
echo ""

echo "6. Проверка метрик в Prometheus напрямую:"
echo "   Попробуйте запросы:"
echo "   - otelcol_exporter_sent_spans_total{job=\"otel-collector\"}"
echo "   - otelcol_receiver_accepted_spans_total{job=\"otel-collector\"}"
echo "   - rate(otelcol_exporter_sent_spans_total{job=\"otel-collector\"}[1m])"
echo ""

echo "7. Проверка, отправляют ли сервисы трейсы (проверка одного сервиса):"
echo "   Логи auth-service:"
ps aux | grep "auth-service" | grep -v grep | head -1 || echo "   Сервис не запущен"
echo ""

echo "8. Тест отправки трейса (сделайте HTTP запрос к сервису):"
echo "   curl http://localhost:8081/health"
echo "   Затем проверьте метрики через 5-10 секунд"
echo ""


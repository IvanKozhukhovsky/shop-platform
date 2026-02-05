#!/bin/bash

echo "=== Проверка метрик OTEL Collector ==="
echo ""

echo "1. Проверка доступности метрик OTEL Collector на порту 8888:"
curl -s http://localhost:8888/metrics | grep -E "otelcol_exporter_sent|otelcol_receiver" | head -20
echo ""

echo "2. Проверка всех метрик с 'exporter' в названии:"
curl -s http://localhost:8888/metrics | grep "exporter" | head -20
echo ""

echo "3. Проверка метрик с 'sent' в названии:"
curl -s http://localhost:8888/metrics | grep "sent" | head -20
echo ""

echo "4. Проверка статуса таргета otel-collector в Prometheus:"
echo "Откройте http://localhost:9090/targets и проверьте статус 'otel-collector'"
echo ""

echo "5. Проверка метрик напрямую в Prometheus:"
echo "Откройте http://localhost:9090/graph и выполните запрос:"
echo "  sum by (exporter) (rate(otelcol_exporter_sent_spans{job=\"otel-collector\"}[1m]))"
echo "  или"
echo "  sum by (exporter) (rate(otelcol_exporter_sent_metric_points{job=\"otel-collector\"}[1m]))"
echo ""

echo "6. Проверка логов OTEL Collector:"
docker logs shop-otel-collector --tail 50 | grep -E "error|warn|sent|export" || echo "Нет ошибок в логах"
echo ""

echo "7. Проверка, что сервисы отправляют трейсы:"
echo "Проверьте логи одного из сервисов на наличие ошибок OTEL:"
echo "  task logs:auth-service | grep -i otel"
echo ""


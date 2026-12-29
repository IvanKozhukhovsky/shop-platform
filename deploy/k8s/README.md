# Kubernetes Deployment

Манифесты для развертывания сервисов в Kubernetes с использованием kustomize.

## Структура

```
deploy/k8s/
├── base/                    # Базовые манифесты
│   ├── auth-service/
│   ├── catalog-service/
│   ├── inventory-service/
│   ├── orders-service/
│   ├── payments-service/
│   ├── notification-service/
│   ├── reporting-service/
│   ├── api-gateway/
│   ├── configmap.yaml
│   ├── secrets-example.yaml
│   └── kustomization.yaml
└── overlays/
    ├── development/         # Конфигурация для dev
    └── production/          # Конфигурация для prod
```

## Подготовка

1. Создайте секреты для всех сервисов (auth, catalog, inventory, orders, payments, notification, reporting, api-gateway):

```bash
# Пример для auth-service
kubectl create secret generic auth-secrets \
  --from-literal=database-url='postgres://...' \
  --from-literal=jwt-secret='your-secret' \
  --from-literal=jwt-refresh-secret='your-refresh-secret'
```

Полный список секретов и ключей — в файле `base/secrets-example.yaml` (используйте как шаблон, не коммитьте реальные значения).

Задайте два разных случайных значения `service-token` в секретах `orders-secrets` и `payments-secrets`. Первое используют Gateway и Orders, второе используют Orders и Payments. Задайте одинаковый `jwt-secret` для Auth и Gateway. Не применяйте шаблон с пустыми значениями.

В development провайдер платежей по умолчанию `mock`. В production явно укажите `mock` или `stripe` в ключе `provider` секрета `payments-secrets`. Для Stripe в этом же секрете задайте `stripe-secret-key` и `stripe-webhook-secret`. В Stripe укажите HTTPS-адрес Gateway с путём `/api/v1/payments/webhooks/stripe`. Маршрут принимает только POST. Проверку подписи выполняет Payments.

В `app-config` ключ `orders-currency` задаёт валюту цен каталога и валюту отчётов по умолчанию. Перед запуском примените SQL-миграции всех сервисов.

2. Примените манифесты для выбранной среды.

```bash
# Development
kubectl apply -k deploy/k8s/overlays/development

# Production
kubectl apply -k deploy/k8s/overlays/production
```

## Проверка

```bash
# Проверить статус подов
kubectl get pods -l project=shop-platform

# Проверить логи
kubectl logs -l app=auth-service

# Проверить сервисы
kubectl get svc
```

## Масштабирование

Для **api-gateway**, **orders-service** и **catalog-service** включены **HPA** (CPU ~70%) и **PodDisruptionBudget** (`minAvailable: 1`). Реплики из overlay (`replicas` в kustomization) задают желаемое число подов; HPA может изменить фактическое количество в пределах `minReplicas`/`maxReplicas`.

```bash
# Увеличить количество реплик
kubectl scale deployment auth-service --replicas=3

# Или отредактировать kustomization.yaml в overlay
```

## Ingress и TLS (production)

В overlay `production` добавлен `api-gateway-ingress.yaml` (класс **nginx**, хост `shop.example.com`). Перед применением:

1. Замените `host` и имя секрета `api-gateway-tls` на свои.
2. Создайте TLS-секрет, например: `kubectl create secret tls api-gateway-tls --cert=tls.crt --key=tls.key`.

## Метрики для HPA по HTTP (опционально)

Для масштабирования по RPS/latency установите **Prometheus Adapter** или **KEDA** и замените блок `metrics` в HPA на `Pods`/`External` метрики.

## Обновление

При выкатке нового образа:

```bash
# Перезапуск деплоймента (например, при теге latest)
kubectl rollout restart deployment/auth-service
```




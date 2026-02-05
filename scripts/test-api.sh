#!/bin/bash

# Скрипт для быстрого тестирования API

BASE_URL="http://localhost:8080"

# Цвета
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${BLUE}=== Тестирование Shop Platform API ===${NC}\n"

# Проверка доступности API Gateway
echo -e "${YELLOW}1. Проверка доступности API Gateway...${NC}"
if ! curl -s "$BASE_URL/health" > /dev/null; then
  echo -e "${RED}✗ API Gateway недоступен${NC}"
  exit 1
fi
echo -e "${GREEN}✓ API Gateway доступен${NC}\n"

# Получение токена
echo -e "${YELLOW}2. Получение токена...${NC}"

# Сначала пробуем напрямую через auth-service (порт 8081)
AUTH_URL="http://localhost:8081"
LOGIN_RESPONSE=$(curl -s -X POST "$AUTH_URL/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"email": "user@example.com", "password": "password123"}')

# Проверяем, является ли ответ JSON объектом
if echo "$LOGIN_RESPONSE" | jq -e '.access_token' > /dev/null 2>&1; then
  TOKEN=$(echo "$LOGIN_RESPONSE" | jq -r '.access_token')
elif echo "$LOGIN_RESPONSE" | jq -e '.error' > /dev/null 2>&1; then
  # Если есть ошибка, пробуем зарегистрироваться
  echo -e "${YELLOW}   Пользователь не найден, попытка регистрации...${NC}"
  
  REGISTER_RESPONSE=$(curl -s -X POST "$AUTH_URL/auth/register" \
    -H "Content-Type: application/json" \
    -d '{"email": "user@example.com", "password": "password123"}')
  
  if echo "$REGISTER_RESPONSE" | jq -e '.user_id' > /dev/null 2>&1; then
    echo -e "${GREEN}   ✓ Пользователь зарегистрирован${NC}"
    # Пробуем войти снова
    LOGIN_RESPONSE=$(curl -s -X POST "$AUTH_URL/auth/login" \
      -H "Content-Type: application/json" \
      -d '{"email": "user@example.com", "password": "password123"}')
    
    if echo "$LOGIN_RESPONSE" | jq -e '.access_token' > /dev/null 2>&1; then
      TOKEN=$(echo "$LOGIN_RESPONSE" | jq -r '.access_token')
    else
      echo -e "${RED}✗ Ошибка входа после регистрации: $LOGIN_RESPONSE${NC}"
      exit 1
    fi
  else
    # Проверяем, может быть пользователь уже существует
    if echo "$REGISTER_RESPONSE" | grep -q "already exists\|User already exists" 2>/dev/null; then
      echo -e "${YELLOW}   Пользователь уже существует, пробуем войти...${NC}"
      LOGIN_RESPONSE=$(curl -s -X POST "$AUTH_URL/auth/login" \
        -H "Content-Type: application/json" \
        -d '{"email": "user@example.com", "password": "password123"}')
      
      if echo "$LOGIN_RESPONSE" | jq -e '.access_token' > /dev/null 2>&1; then
        TOKEN=$(echo "$LOGIN_RESPONSE" | jq -r '.access_token')
      else
        echo -e "${RED}✗ Ошибка входа: $LOGIN_RESPONSE${NC}"
        echo -e "${YELLOW}   Попробуйте использовать другой email или проверьте пароль${NC}"
        exit 1
      fi
    else
      echo -e "${RED}✗ Ошибка регистрации: $REGISTER_RESPONSE${NC}"
      echo -e "${YELLOW}   Возможные причины:${NC}"
      echo -e "${YELLOW}   - База данных не инициализирована (выполните: task infra:schemas:init)${NC}"
      echo -e "${YELLOW}   - Миграции не применены (выполните: task migrate:up:auth)${NC}"
      echo -e "${YELLOW}   - Auth-service не запущен или недоступен${NC}"
      exit 1
    fi
  fi
else
  echo -e "${RED}✗ Неожиданный ответ от auth-service: $LOGIN_RESPONSE${NC}"
  exit 1
fi

if [ "$TOKEN" == "null" ] || [ -z "$TOKEN" ]; then
  echo -e "${RED}✗ Не удалось получить токен${NC}"
  exit 1
fi

echo -e "${GREEN}✓ Токен получен${NC}\n"

# Создание товара
echo -e "${YELLOW}3. Создание товара...${NC}"
PRODUCT=$(curl -s -X POST "$BASE_URL/api/v1/products" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{
    \"sku\": \"TEST-$(date +%s)\",
    \"name\": \"Тестовый товар\",
    \"price_cents\": 10000,
    \"enabled\": true
  }")

# Проверяем, является ли ответ валидным JSON с полем id
if ! echo "$PRODUCT" | jq -e '.id' > /dev/null 2>&1; then
  echo -e "${RED}✗ Ошибка создания товара: $PRODUCT${NC}"
  exit 1
fi

PRODUCT_ID=$(echo "$PRODUCT" | jq -r '.id')

if [ "$PRODUCT_ID" == "null" ] || [ -z "$PRODUCT_ID" ]; then
  echo -e "${RED}✗ Ошибка создания товара: $PRODUCT${NC}"
  exit 1
fi

echo -e "${GREEN}✓ Товар создан: $PRODUCT_ID${NC}"
echo "   Название: $(echo $PRODUCT | jq -r '.name')"
echo "   Цена: $(echo $PRODUCT | jq -r '.price_cents') центов"
echo ""

# Пополнение склада
echo -e "${YELLOW}4. Пополнение склада...${NC}"
STOCK_RESPONSE=$(curl -s -X POST "$BASE_URL/api/v1/stocks/adjust" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: test-stock-$(date +%s)" \
  -d "{\"product_id\": \"$PRODUCT_ID\", \"delta\": 50}")

# Проверяем, является ли ответ валидным JSON с полем qty
if ! echo "$STOCK_RESPONSE" | jq -e '.qty' > /dev/null 2>&1; then
  echo -e "${RED}✗ Ошибка пополнения склада: $STOCK_RESPONSE${NC}"
  exit 1
fi

STOCK_QTY=$(echo "$STOCK_RESPONSE" | jq -r '.qty')

if [ "$STOCK_QTY" == "null" ]; then
  echo -e "${RED}✗ Ошибка пополнения склада: $STOCK_RESPONSE${NC}"
  exit 1
fi

echo -e "${GREEN}✓ Склад пополнен: $STOCK_QTY единиц${NC}\n"

# Создание заказа
echo -e "${YELLOW}5. Создание заказа...${NC}"
ORDER=$(curl -s -X POST "$BASE_URL/api/v1/orders" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"items\": [{\"product_id\": \"$PRODUCT_ID\", \"qty\": 1}]}")

# Проверяем, является ли ответ валидным JSON с полем id
if ! echo "$ORDER" | jq -e '.id' > /dev/null 2>&1; then
  echo -e "${RED}✗ Ошибка создания заказа: $ORDER${NC}"
  exit 1
fi

ORDER_ID=$(echo "$ORDER" | jq -r '.id')

if [ "$ORDER_ID" == "null" ] || [ -z "$ORDER_ID" ]; then
  echo -e "${RED}✗ Ошибка создания заказа: $ORDER${NC}"
  exit 1
fi

echo -e "${GREEN}✓ Заказ создан: $ORDER_ID${NC}"
echo "   Статус: $(echo $ORDER | jq -r '.status')"
echo "   Сумма: $(echo $ORDER | jq -r '.total_cents') центов"
echo ""

# Ожидание обработки
echo -e "${YELLOW}6. Ожидание обработки заказа (5 секунд)...${NC}"
sleep 5

# Проверка статуса заказа
echo -e "${YELLOW}7. Проверка статуса заказа...${NC}"
ORDER_STATUS=$(curl -s -X GET "$BASE_URL/api/v1/orders/$ORDER_ID" \
  -H "Authorization: Bearer $TOKEN" | jq -r '.status')

if [ "$ORDER_STATUS" == "null" ]; then
  echo -e "${RED}✗ Ошибка получения заказа${NC}"
  exit 1
fi

echo -e "${GREEN}✓ Статус заказа: $ORDER_STATUS${NC}\n"

# Итоги
echo -e "${BLUE}=== Итоги ===${NC}"
echo "Товар ID: $PRODUCT_ID"
echo "Заказ ID: $ORDER_ID"
echo "Статус заказа: $ORDER_STATUS"
echo ""
echo -e "${GREEN}Тестирование завершено успешно!${NC}"


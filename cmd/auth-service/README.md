# Auth Service

Микросервис для аутентификации и авторизации пользователей в платформе электронной коммерции.

## Функциональность

- **Регистрация пользователей** (`POST /auth/register`)
- **Вход в систему** (`POST /auth/login`)
- **Обновление токенов** (`POST /auth/refresh`)
- **Получение информации о текущем пользователе** (`GET /auth/me`)

## Технологии

- **Go 1.21+**
- **Chi** - HTTP роутер
- **pgx** - PostgreSQL драйвер
- **JWT (HS256)** - JSON Web Tokens для аутентификации
- **Prometheus** - метрики
- **OpenTelemetry** - трейсинг
- **bcrypt** - хеширование паролей

## Требования

- Go 1.21+
- PostgreSQL 16+
- Docker (для тестов)

## Установка и запуск

### 1. Применение миграций

```bash
# Убедитесь, что PostgreSQL запущен
task infra:up

# Примените миграции auth схемы
task migrate:up:auth
```

Или вручную:

```bash
migrate -path infra/sql/auth \
  -database "postgres://postgres:postgres@localhost:5432/shop?sslmode=disable&search_path=auth" \
  up
```

### 2. Настройка переменных окружения

```bash
export PORT=8081
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/shop?sslmode=disable&search_path=auth"
export JWT_SECRET="your-secret-key-change-in-production"
export JWT_REFRESH_SECRET="your-refresh-secret-key"
export JWT_EXPIRATION_MINUTES=60
export REFRESH_EXPIRATION_DAYS=7
export LOG_LEVEL="info"
```

### 3. Запуск сервиса

```bash
# Используя Taskfile
task svc:auth:run

# Или напрямую
go run ./cmd/auth-service
```

## API Endpoints

### POST /auth/register

Регистрация нового пользователя.

**Request:**
```bash
http POST :8081/auth/register \
  email="user@example.com" \
  password="securePassword123" \
  role="customer"
```

**Response (201):**
```json
{
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "email": "user@example.com",
  "role": "customer"
}
```

### POST /auth/login

Вход в систему и получение JWT токенов.

**Request:**
```bash
http POST :8081/auth/login \
  email="user@example.com" \
  password="securePassword123"
```

**Response (200):**
```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "expires_in": 3600
}
```

### POST /auth/refresh

Обновление access токена с помощью refresh токена.

**Request:**
```bash
http POST :8081/auth/refresh \
  refresh_token="eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
```

**Response (200):**
```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "expires_in": 3600
}
```

### GET /auth/me

Получение информации о текущем пользователе.

**Request:**
```bash
http GET :8081/auth/me \
  Authorization:"Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
```

**Response (200):**
```json
{
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "email": "user@example.com",
  "role": "customer"
}
```

## Примеры использования

### Полный цикл: регистрация → вход → получение профиля

```bash
# 1. Регистрация
REGISTER_RESPONSE=$(http POST :8081/auth/register \
  email="newuser@example.com" \
  password="mypassword123")

# 2. Вход
LOGIN_RESPONSE=$(http POST :8081/auth/login \
  email="newuser@example.com" \
  password="mypassword123")

# Извлекаем access_token (в реальности используйте jq)
ACCESS_TOKEN=$(echo $LOGIN_RESPONSE | jq -r '.access_token')

# 3. Получение профиля
http GET :8081/auth/me \
  Authorization:"Bearer $ACCESS_TOKEN"
```

### Использование с curl

```bash
# Регистрация
curl -X POST http://localhost:8081/auth/register \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123",
    "role": "customer"
  }'

# Вход
curl -X POST http://localhost:8081/auth/login \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "password123"
  }'

# Получение профиля
curl -X GET http://localhost:8081/auth/me \
  -H "Authorization: Bearer YOUR_ACCESS_TOKEN"
```

## Метрики Prometheus

Сервис предоставляет метрики на эндпоинте `/metrics`:

- `auth_logins_total{status="success|failed|error"}` - общее количество попыток входа
- `auth_failed_logins_total` - количество неуспешных попыток входа
- `auth_request_duration_seconds{operation="login|register|refresh|me"}` - длительность запросов (включая p95)
- `http_requests_total{method,route,status}` - общие HTTP метрики
- `http_request_duration_seconds{method,route}` - длительность HTTP запросов

Пример запроса метрик:

```bash
curl http://localhost:8081/metrics
```

## База данных

Сервис использует схему `auth` в PostgreSQL со следующими таблицами:

- `users` - пользователи (id, email, pass_hash, role, created_at)
- `refresh_tokens` - refresh токены (id, user_id, exp_at, revoked, created_at)

## Тестирование

### Интеграционные тесты

Интеграционные тесты используют testcontainers-go для запуска PostgreSQL в Docker:

```bash
# Запустить интеграционные тесты
go test -v -tags=integration ./internal/auth/...

# Или используя Taskfile
task test:integration
```

### Unit тесты

```bash
# Запустить unit тесты
go test -v -short ./internal/auth/...

# Или
task test:unit
```

## Health Check

Сервис предоставляет эндпоинт для проверки здоровья:

```bash
curl http://localhost:8081/health
```

Ожидаемый ответ: `OK`

## Структура проекта

```
cmd/auth-service/
  main.go              # Точка входа приложения
  README.md            # Документация

internal/auth/
  models.go            # Модели данных
  repository.go        # Работа с БД
  service.go          # Бизнес-логика
  jwt.go              # JWT операции
  handlers.go         # HTTP обработчики
  repository_test.go  # Интеграционные тесты репозитория
  service_test.go     # Интеграционные тесты сервиса

infra/sql/auth/
  001_create_schema.up.sql    # Миграция создания схемы
  001_create_schema.down.sql   # Откат миграции

docs/openapi/
  auth-service.yaml            # OpenAPI спецификация
```

## Переменные окружения

| Переменная | Описание | По умолчанию |
|-----------|----------|--------------|
| `PORT` | Порт для HTTP сервера | `8081` |
| `DATABASE_URL` | URL подключения к PostgreSQL | `postgres://postgres:postgres@localhost:5432/shop?sslmode=disable&search_path=auth` |
| `JWT_SECRET` | Секретный ключ для подписи access токенов | `dev-secret-key-change-in-production` |
| `JWT_REFRESH_SECRET` | Секретный ключ для подписи refresh токенов | `dev-refresh-secret-key` |
| `JWT_EXPIRATION_MINUTES` | Время жизни access токена (минуты) | `60` |
| `REFRESH_EXPIRATION_DAYS` | Время жизни refresh токена (дни) | `7` |
| `LOG_LEVEL` | Уровень логирования (debug, info, warn, error) | `info` |
| `JAEGER_ENDPOINT` | URL эндпоинта Jaeger для трейсинга | `http://localhost:14268/api/traces` |

## Безопасность

- Пароли хешируются с использованием bcrypt
- JWT токены подписываются с использованием HS256
- Access токены имеют короткий срок жизни (по умолчанию 1 час)
- Refresh токены хранятся в БД и могут быть отозваны
- Пароли должны быть минимум 8 символов

**⚠️ ВАЖНО:** В production обязательно установите надежные секретные ключи для JWT!

## Troubleshooting

### Ошибка подключения к БД

Убедитесь, что PostgreSQL запущен и доступен:

```bash
task infra:up
task migrate:up:auth
```

### Ошибка "user already exists"

Email уже зарегистрирован в системе. Используйте другой email или выполните вход.

### Ошибка "Invalid credentials"

Проверьте правильность email и пароля. Учтите, что пароли чувствительны к регистру.

### Ошибка "Token expired"

Access токен истек. Используйте refresh токен для получения нового access токена.

## Логирование

Сервис использует структурированное логирование (JSON формат). Уровень логирования контролируется переменной `LOG_LEVEL`.

Пример лога:

```json
{
  "level": "info",
  "msg": "Server starting",
  "addr": ":8081"
}
```


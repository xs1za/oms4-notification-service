# OMS4 notification service

`OMS4` - микросервис информирования пользователей системы. Начальная реализация поддерживает один канал: email.

## Функции

- Прием запроса на отправку email.
- Постановка команды `email.send` в RabbitMQ.
- Асинхронная отправка email через lightweight worker без Celery.
- Retry и DLQ для неуспешной доставки.
- Хранение версий email-шаблонов и статусов доставок в PostgreSQL.
- Публикация статусов уведомлений в Kafka.
- Базовый health check.

## Технологии

- Python 3.11
- FastAPI
- Uvicorn
- SMTP через стандартный модуль `smtplib`
- confluent-kafka
- RabbitMQ через `pika`

## API

### Health check

```http
GET /health
```

### Отправить email

```http
POST /notifications/email
Content-Type: application/json
```

Тело запроса:

```json
{
  "to": "user@example.com",
  "subject": "OMS notification",
  "body": "Test email notification from OMS4."
}
```

Ответ при успешной постановке в очередь:

```json
{
  "notification_id": "uuid",
  "channel": "email",
  "to": "user@example.com",
  "status": "queued",
  "created_at": "2026-01-20T09:00:00Z"
}
```

Если RabbitMQ недоступен, API вернет `503`. Если SMTP недоступен, worker выполнит retry и затем отправит команду в DLQ `oms4.email.send.dlq`.

PostgreSQL хранит версии email-шаблона email.default и записи доставок. API берет тему и текст письма из запроса. `POST /notifications/email` требует Bearer token пользователя и проверяет RS256 JWT локально по кэшированному JWKS OMS1: `iss=urn:it-spectr:oms1`, `aud=oms-api`, `typ=user`, `exp` и `uid`. Запрос в OMS1 `/auth/verify` на каждом вызове не выполняется. Внутренние команды RabbitMQ этим токеном не защищены.

Публичный контракт используется через Gateway path `POST /v1/notifications/email`; backend path сервиса остается `/notifications/email`.

## Kafka events

- `notification.email_status` - статусы queued, sent, failed, retry и dlq.

Consumer-ов у `notification.email_status` сейчас нет.

Consumer:

- `operations.shift.status_changed` - OMS4 решает, нужно ли уведомление; дубли проверяет по `event_id`.

Ошибки обработки operations.shift.status_changed сохраняются в problem_events; технические повторы идут через RabbitMQ.

Problem events OMS4 публикует audit-события в `oms.audit.v1` через `audit_outbox`; consumer `platform.oms-audit` индексирует их в OpenSearch, невалидные сообщения уходят в `oms.audit.v1.dlq`. Подробности: `platform/docs/AUDIT_PIPELINE.md`.


## RabbitMQ queues

- `oms4.email.send` - основная очередь команд на отправку email.
- `oms4.email.send.retry` - retry-очередь с TTL и возвратом в основную очередь.
- `oms4.email.send.dlq` - dead-letter queue после исчерпания retry.
- `problem-events.retry.5m` - problem events retry queue на 5 минут.
- `problem-events.retry.15m` - problem events retry queue на 15 минут.
- `problem-events.retry.1h` - problem events retry queue на 1 час.
- `problem-events.reprocess` - очередь автоматической повторной обработки problem events.
- `problem-events.reprocess.manual` - очередь ручной повторной обработки problem events.

## Problem events API

Backend paths остаются `/admin/problem-events`. Ops contract публикует их как `/v1/notifications/problem-events`; Gateway выполняет rewrite. Контракт описан в `api/openapi.yaml`.

Режим авторизации задается `OPS_AUTH_MODE`:

- `local_header` разрешен только при `APP_ENV=local`. Запрос требует `X-Operational-Role: operations`, actor записывается как `operations`.
- `oms1_jwt` проверяет Bearer token локально по JWKS и требует роль `manager`, `supervisor` или `administrator`. В audit записываются `actor_id=uid` и `actor_name=sub`.

Non-local запуск с `OPS_AUTH_MODE=local_header` завершается configuration error при загрузке настроек.

На dev- и production-стендах используется `OPS_AUTH_MODE=oms1_jwt`. `local_header` применяется только в локальных тестах.

```http
GET /admin/problem-events
GET /admin/problem-events/{problemEventId}
POST /admin/problem-events/{problemEventId}/reprocess
POST /admin/problem-events/{problemEventId}/ignore
POST /admin/problem-events/{problemEventId}/manual-review
POST /admin/problem-events/{problemEventId}/dlq
```

## Проверка JWT и JWKS

OMS4 кэширует публичные ключи OMS1 по `kid`. Кэш обновляется по TTL и при появлении неизвестного `kid`, поэтому rotation поддерживается без запроса к OMS1 на каждый API call. При холодном кэше и недоступном JWKS source сервис отвечает `503` с кодом `auth_keys_unavailable`; при известном ключе в кэше запросы продолжают работать во время отказа OMS1. Authorization header и payload событий не логируются.

## Переменные окружения

| Переменная | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `SERVICE_NAME` | `OMS4` | Имя сервиса |
| `APP_ENV` | `local` | Среда: `local` для Dev/Kind, любое другое значение считается non-local |
| `OPS_AUTH_MODE` | `oms1_jwt` | Авторизация Ops API: `oms1_jwt` для стендов, `local_header` только для local-тестов |
| `OMS1_AUTH_BASE_URL` | `http://oms1.oms.svc.cluster.local` | Base URL OMS1 |
| `OMS1_JWKS_URL` | `http://oms1.oms.svc.cluster.local/.well-known/jwks.json` | JWKS OMS1 для локальной проверки JWT |
| `JWKS_CACHE_TTL_SECONDS` | `300` | TTL кэша публичных ключей |
| `JWKS_TIMEOUT_SECONDS` | `3` | Timeout запроса JWKS |
| `JWKS_FAILURE_BACKOFF_SECONDS` | `30` | Пауза между повторами после отказа JWKS |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka.oms.svc.cluster.local:9092` | Kafka bootstrap servers |
| `KAFKA_SHIFT_STATUS_GROUP_ID` | `oms4.shift-status-notifications` | Consumer group для `operations.shift.status_changed` |
| `SMTP_HOST` | `localhost` | SMTP host |
| `SMTP_PORT` | `1025` | SMTP port |
| `SMTP_USERNAME` | пусто | SMTP пользователь |
| `SMTP_PASSWORD` | пусто | SMTP пароль |
| `EMAIL_FROM` | `noreply@example.local` | Отправитель писем |
| `RABBITMQ_URL` | `amqp://oms:oms@rabbitmq.oms.svc.cluster.local:5672/%2F` | RabbitMQ connection URL |
| `RABBITMQ_EXCHANGE` | `oms.commands` | Exchange команд |
| `RABBITMQ_DLX_EXCHANGE` | `oms.commands.dlx` | Exchange DLQ |
| `EMAIL_SEND_QUEUE` | `oms4.email.send` | Основная email queue |
| `EMAIL_RETRY_QUEUE` | `oms4.email.send.retry` | Retry queue |
| `EMAIL_DLQ_QUEUE` | `oms4.email.send.dlq` | DLQ queue |
| `EMAIL_RETRY_DELAY_MS` | `30000` | Задержка retry |
| `EMAIL_MAX_RETRIES` | `3` | Максимум retry перед DLQ |
| `PROBLEM_EVENTS_RETRY_EXCHANGE` | `problem-events.retry.exchange` | Exchange retry problem events |
| `PROBLEM_EVENTS_REPROCESS_EXCHANGE` | `problem-events.reprocess.exchange` | Exchange reprocess problem events |
| `PROBLEM_EVENTS_RETRY_5M_QUEUE` | `problem-events.retry.5m` | Retry queue 5 минут |
| `PROBLEM_EVENTS_RETRY_15M_QUEUE` | `problem-events.retry.15m` | Retry queue 15 минут |
| `PROBLEM_EVENTS_RETRY_1H_QUEUE` | `problem-events.retry.1h` | Retry queue 1 час |
| `PROBLEM_EVENTS_REPROCESS_QUEUE` | `problem-events.reprocess` | Очередь автоматической повторной обработки |
| `PROBLEM_EVENTS_MANUAL_REPROCESS_QUEUE` | `problem-events.reprocess.manual` | Очередь ручной повторной обработки |

## Локальный запуск

Для локального тестирования удобно поднять MailHog или аналогичный SMTP-сервер.

```bash
docker run --rm -p 1025:1025 -p 8025:8025 mailhog/mailhog
```

Запуск сервиса:

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
set SMTP_HOST=localhost
set SMTP_PORT=1025
set APP_ENV=local
set OPS_AUTH_MODE=local_header
uvicorn app.main:app --reload --host 0.0.0.0 --port 8004
```

Для secure Ops mode задайте `APP_ENV=staging` (или `production`) и `OPS_AUTH_MODE=oms1_jwt`; запуск с `local_header` вне `local` будет отклонен.

Встроенный Swagger UI FastAPI для OMS4:

```text
http://localhost:8004/docs
```

Это Swagger только текущего сервиса OMS4. Общая Swagger UI страница для единой спецификации `platform/contracts/openapi_oms_microservices.json` запускается отдельно из корня проекта и открывается без `/docs`:

```powershell
docker rm -f oms-swagger-ui 2>$null
docker run -d --rm `
  --name oms-swagger-ui `
  -p 8088:8080 `
  -e SWAGGER_JSON=/spec/platform/contracts/openapi_oms_microservices.json `
  -v "D:/ProjectsDocker/extrawork:/spec" `
  swaggerapi/swagger-ui:v5.17.14
```

```text
http://localhost:8088
```

MailHog UI, если MailHog запущен локально командой выше:

```text
http://localhost:8025
```

Через Gateway доступны API и операционный health endpoint `http://ops.oms.test/oms4/health`. Встроенный Swagger UI через Gateway не публикуется; для него используйте port-forward из раздела Kubernetes.

## Docker

```bash
docker build -t oms4:latest .
docker run --rm -p 8004:8000 -e SMTP_HOST=host.docker.internal -e SMTP_PORT=1025 oms4:latest
```

## Kubernetes

```bash
kubectl apply -f ../platform/k8s/namespace.yaml
kubectl apply -f ../platform/k8s/rabbitmq-dev.yaml
kubectl apply -f ../platform/k8s/mailhog.yaml
kubectl apply -f k8s/configmap.yaml -f k8s/postgres.yaml -f k8s/deployment.yaml -f k8s/service.yaml
kubectl -n oms port-forward svc/oms4 8004:80
```

`k8s/deployment.yaml` создает `oms4`, `oms4-email-worker`, `oms4-problem-event-worker`, `oms4-problem-event-relay` и `oms4-audit-relay`. Письма складываются в MailHog `http://mailhog.oms.local` или `http://localhost:8025` после port-forward.

Перед применением `deployment.yaml` создать `oms4-secret` из `.env.k8s.oms1` по инструкции `platform/docs/K8S_FULL_SETUP.md`.

После port-forward встроенный Swagger UI OMS4 доступен по адресу:

```text
http://localhost:8004/docs
```

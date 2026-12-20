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

## Настройки уведомлений OMS4

OMS4 хранит runtime-настройки доставки в таблице `notification_settings` (миграция `app/migrations/005_notification_settings.sql`) и предоставляет ops API:

| Метод | Gateway path | Backend path OMS4 | Роли |
| --- | --- | --- | --- |
| GET | `/v1/notification-settings` | `/admin/notification-settings` | `manager`, `supervisor`, `administrator` |
| PATCH | `/v1/notification-settings` | `/admin/notification-settings` | только `administrator` |

В `OPS_AUTH_MODE=oms1_jwt` отсутствующий или невалидный JWT возвращает `401 invalid_token`. GET без роли оператора возвращает `403 operator_role_required`, PATCH без роли `administrator` — `403 administrator_role_required`. В локальном режиме `local_header` используется `X-Operational-Role: operations`. Формат ошибок: `{"detail":{"code":"...","message":"..."}}`; для `invalid_setting` добавляется `detail.field`.

`GET` возвращает `200` со списком `items` в стабильном порядке: редактируемые `runtime`-настройки, редактируемые настройки `next_run`, read-only расписание CronJob и read-only секреты. Для редактируемой настройки отдаются `key`, `value`, `default_value`, `type`, `editable`, `source` (`override` или `default`), `apply_mode`, `apply_comment`, `constraints`, `updated_at` в UTC RFC 3339 и `updated_by`. Значение по умолчанию берётся из ENV/ConfigMap, а при отсутствии — из реестра OMS4. Приоритет значений: override в `notification_settings` → ENV/ConfigMap через `settings` → значение по умолчанию. Некорректный сохранённый override не применяется: GET и resolver возвращают значение по умолчанию и пишут warning в лог.

Для секретов `TELEGRAM_WEBHOOK_PATH_SECRET`, `TELEGRAM_BOT_TOKEN`, `NOTIFICATION_ENCRYPTION_KEY` и `OFFER_URL_ENCRYPTION_KEY` отдаются только `value: null`, `configured: true|false`, `type: "secret"`, `editable: false`, `apply_mode: "secret_restart"` и `apply_comment`; значения секретов не попадают в API, аудит и логи. `NOTIFICATION_STATS_RECALC_SCHEDULE` отдаётся только для просмотра с `type: "cron"`, `source: "default"` и `apply_mode: "kubernetes_manifest"`; его значение задаётся в `spec.schedule` CronJob `oms4-channel-stats-recalc`.

`PATCH` принимает JSON-объект `{ "<KEY>": <value> }`, содержащий только редактируемые несекретные настройки. Пустое тело возвращает `422 empty_patch`, неизвестный ключ — `422 unknown_setting`, попытка изменить секрет или расписание CronJob — `422 setting_not_editable`, неверный тип, диапазон или URL — `422 invalid_setting` с `detail.field`. Все ключи и значения проверяются до записи; затем overrides и audit-событие сохраняются в одной транзакции. Значение `null` удаляет override и возвращает значение по умолчанию. Успешный ответ `200` содержит полный список в формате GET; локальный кэш resolver инвалидируется после коммита, остальные pod и worker-процессы видят изменения в пределах `NOTIFICATION_SETTINGS_CACHE_TTL_SECONDS=30` секунд.

| `apply_mode` | Где применяется | Комментарий для web-интерфейса |
| --- | --- | --- |
| `runtime` | Новые операции в работающем OMS4 без перезапуска | `Применяется к новым операциям в течение 30 секунд без перезапуска OMS4` |
| `next_run` | Следующий запуск CronJob пересчёта статистики | `Применяется при следующем запуске CronJob; перезапуск OMS4 не требуется` |
| `kubernetes_manifest` | Только Kubernetes-манифест CronJob | `Меняется в CronJob oms4-channel-stats-recalc через kubectl apply; API только показывает значение` |
| `secret_restart` | Secret `oms4-secret` и `rollout restart` pod OMS4 | `Хранится в Secret oms4-secret; измените Secret и перезапустите pod OMS4` |

После успешного PATCH в `audit_outbox` пишется событие `notification_settings.updated` с `actor_id`, `actor_name`, `trace_id`, списками запрошенных и изменённых ключей и старыми/новыми значениями и источниками только для несекретных настроек. JWT, заголовки авторизации и значения секретов в событие не включаются. Метрики: `oms4_notification_settings_patch_total{result}` и `oms4_notification_settings_cache_age_seconds`; `/metrics` обновляет возраст кэша при scraping.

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
| `NOTIFICATION_SETTINGS_CACHE_TTL_SECONDS` | `30` | TTL кэша overrides resolver; `0` отключает кэш |
| `NOTIFICATION_MAX_ACTIVE_ATTEMPTS` | `2` | Максимум одновременно активных попыток уведомления |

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


## Каналы уведомлений и Telegram

OMS4 хранит реестр каналов (`email`, `telegram`), привязки персон, предпочтения, одноразовые токены Telegram, входящий ящик вебхука и входящий ящик событий персон. Миграция `app/migrations/003_notification_channels.sql` выполняется при старте API и создаёт таблицы каналов, привязок, статистики, доставки и входящих ящиков.

### API

Все маршруты требуют Bearer JWT пользователя с claim `person_id`. Отсутствие `person_id` возвращает `403 performer_account_not_linked`. Формат ошибок: `{"detail":{"code":"...","message":"..."}}`.

| Метод | Backend path | Назначение |
| --- | --- | --- |
| GET | `/notification-channels` | Список включённых каналов, статус привязки, маскированный адрес, `is_preferred`, `rank` и последний суточный снимок статистики |
| PUT | `/notification-channels/preferred` | Выбор основного канала, тело `{"channel_code":"telegram"}` |
| POST | `/notification-channels/telegram/link` | Одноразовая ссылка `https://t.me/<bot>?start=<token>`, ответ `201` |
| POST | `/notification-channels/telegram/link/{link_id}/confirm` | Подтверждение привязки из PWA |
| DELETE | `/notification-channels/telegram` | Отвязка Telegram, ответ `204` |

Создание ссылки, подтверждение привязки и выбор основного канала требуют согласия `offer_notifications` в claim `consents`; без согласия возвращается `409 consent_required`. Удаление привязки через `DELETE` доступно без согласия. Ссылка живёт `TELEGRAM_LINK_TTL_SECONDS` секунд, в базе хранится только SHA-256 хеш токена. Привязка остаётся `pending` до `confirm`; при отвязке адрес и хеш очищаются.

### Вебхук Telegram

`POST /webhooks/telegram` (публичный путь `/v1/webhooks/telegram`) проверяет заголовок `X-Telegram-Bot-Api-Secret-Token`, очищает payload от текста сообщения, `/start` токена и raw `chat_id` и вставляет строку в `telegram_webhook_updates` с `ON CONFLICT (update_id) DO NOTHING`. Ответ `200 {"ok":true}` возвращается только после коммита. Неверный секрет даёт `401 invalid_webhook_secret`, не POST — `405 method_not_allowed`, некорректное обновление — `400 invalid_update`, ошибка БД — `500 webhook_store_unavailable`.

Воркер вебхука работает в потоке OMS4, забирает обновления пачками `FOR UPDATE SKIP LOCKED`, ставит lease на `TELEGRAM_WEBHOOK_LEASE_SECONDS` и увеличивает `attempts` до обработки. При ошибке до `TELEGRAM_WEBHOOK_MAX_ATTEMPTS` строка возвращается в `received` с задержкой `TELEGRAM_WEBHOOK_RETRY_DELAY_SECONDS`, после лимита переходит в `failed` и создаёт problem event. Успешный `/start <token>` создаёт `pending`-привязку и переводит токен в `chat_received`, бот отвечает пользователю; `confirm` из PWA переводит привязку в `active`, токен в `confirmed`.

### Синхронизация персон

Консьюмер группы `oms4.performer-channels` читает `people.performer.v1` и пишет события в `performer_event_inbox`. `people.performer_profile.changed` синхронизирует подтверждённый email: пустой email отключает привязку, смена адреса отключает старую и создаёт новую, конфликт с другой персоной фиксируется статусом `conflict` и problem event без перехвата адреса. Устаревшая версия события получает статус `ignored`. `people.merged` переносит привязки и предпочтение дубля на каноническую персону, объединяет счётчики статистики, помечает `calculated_at = NULL` для ближайшего суточного пересчёта, переносит `offer_notifications` и `telegram_link_tokens` дубля и удаляет строки дубля. Повтор `event_id` не применяется.

### Настройки и секреты

ConfigMap `k8s/configmap.yaml`:

| Переменная | Значение по умолчанию |
| --- | --- |
| `KAFKA_PERFORMER_CHANNELS_GROUP_ID` | `oms4.performer-channels` |
| `KAFKA_PERFORMER_CHANNELS_AUTO_OFFSET_RESET` | `latest` |
| `TELEGRAM_BOT_USERNAME` | `oms_offer_bot` |
| `TELEGRAM_API_BASE_URL` | `https://api.telegram.org` |
| `TELEGRAM_LINK_TTL_SECONDS` | `900` |
| `TELEGRAM_LINK_RATE_LIMIT_PER_MINUTE` | `10` |
| `TELEGRAM_WEBHOOK_MAX_ATTEMPTS` | `5` |
| `TELEGRAM_WEBHOOK_LEASE_SECONDS` | `60` |
| `TELEGRAM_WEBHOOK_RETRY_DELAY_SECONDS` | `30` |
| `NOTIFICATION_STATS_WINDOW_DAYS` | `90` |
| `NOTIFICATION_STATS_MIN_SAMPLE` | `3` |
| `NOTIFICATION_STATS_RECALC_SCHEDULE` | `0 4 * * *` |
| `NOTIFICATION_STATS_RECALC_BATCH` | `100` |

Secret `oms4-secret` должен содержать `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_PATH_SECRET` (устаревшее имя `TELEGRAM_WEBHOOK_SECRET` поддерживается как fallback) и `NOTIFICATION_ENCRYPTION_KEY` (AES-GCM ключ, 32 байта в base64). В production без `NOTIFICATION_ENCRYPTION_KEY` сервис не стартует. Пример дополнения секрета:

```powershell
kubectl -n oms patch secret oms4-secret --type merge -p '{"stringData":{"TELEGRAM_BOT_TOKEN":"<bot-token>","TELEGRAM_WEBHOOK_PATH_SECRET":"<webhook-secret>","NOTIFICATION_ENCRYPTION_KEY":"<base64-32-bytes>"}}'
```

Адреса email и Telegram `chat_id` шифруются AES-GCM, в БД хранятся только шифротекст и SHA-256 хеш нормализованного адреса. Секреты, токены, `chat_id` и текст сообщений не логируются.

### Метрики

`GET /metrics` отдаёт `oms4_channel_binding_total{channel,status}`, `oms4_telegram_webhook_lag_seconds`, `oms4_telegram_webhook_failed_total{reason}` и `oms4_performer_channel_sync_total{result}`. Лаг вебхука считается по самому старому необработанному обновлению.

### Остановка

Потребители Kafka и воркер вебхука работают в не-daemon потоках и проверяют stop-event. При SIGTERM API перестаёт принимать новые сообщения, завершает текущую транзакцию и коммитит offset или `processed_at`, затем закрывает соединения. В `k8s/deployment.yaml` для основного pod и worker deployments заданы `terminationGracePeriodSeconds: 30` и `preStop` sleep 5 секунд.

## Доставка офферов и ранжирование каналов

OMS4 читает топик `operations.offer.v1` группой `oms4.offers`, дедуплицирует события в `offer_event_inbox`, применяет их по `aggregate_version` и хранит уведомления в `offer_notifications`, попытки в `notification_attempts`, статистику в `person_channel_stats`. Миграция `app/migrations/004_offer_delivery.sql` создаёт `offer_link_rate_limits` с индексом по `window_started_at`, добавляет `offer_notifications.error_code`, `notification_attempts.tracking_token_encrypted` и засевает активные шаблоны `offer.invitation.v1` для email и Telegram, если их ещё нет.

### События оффера

- `operations.offer.delivery_requested` создаёт уведомление и до двух попыток: основной и один запасной канал. Повтор с тем же `event_id` или `offer_id` не создаёт дублей. При отсутствии активных привязок уведомление переходит в `failed` с `error_code=no_active_channel`, попытки не создаются.
- `operations.offer.viewed`, `won`, `declined` фиксируют первый ответ по минимальному `responded_at` (`viewed|accepted|declined`) и атрибутируют его по подтверждённому переходу либо единственной доставленной попытке. Без подтверждения и при двух доставленных попытках ответ получает `in_app_unattributed`.
- `operations.offer.lost` переводит уведомление в `cancelled`, отменяет `queued`-попытки с `offer_lost` и сохраняет факт уже отправленных попыток.
- Событие с capability URL в payload отклоняется как contract error, записывается в inbox со статусом `failed` и регистрируется в problem events без ссылки. Устаревшая версия получает `stale`, gap повторяется ограниченное число раз и затем фиксируется как `failed` с problem event.

Capability URL запрашивается воркером у OMS5 `GET /internal/offers/{offer_id}/delivery-link` с сервисным JWT OMS4 из OMS1 `/auth/service-token` (scope `offers:delivery`). Токен кэшируется до истечения и обновляется при `401`. URL хранится только в `offer_notifications.offer_url_encrypted` под ключом `OFFER_URL_ENCRYPTION_KEY` и удаляется через `OFFER_URL_RETENTION_DAYS` после `expires_at`. При ротации ключа старые значения расшифровываются ключом `OFFER_URL_ENCRYPTION_KEY_PREVIOUS`, пока он задан; новый шифруется только текущим ключом.

### Воркеры и очереди RabbitMQ

Каналы работают отдельными процессами `python -m app.channel_worker` с `CHANNEL_CODE=email|telegram`. Конфигурация каналов описана в `app/channel_adapters.py`; email отправляется через существующий `app/email_delivery.py`, Telegram — через Bot API `sendMessage` с лимитами примерно 30 сообщений/сек на бота и 1 сообщение/сек в чат.

Очереди и routing keys:

- `oms4.channel.<code>.send` / `channel.<code>.send`;
- `oms4.channel.<code>.retry` / `channel.<code>.retry` — durable retry-очередь с dead-letter возвратом в send;
- `oms4.channel.<code>.dlq` / `channel.<code>.dlq` — DLQ через `oms.commands.dlx`.

Воркер берёт аренду на `NOTIFICATION_SEND_LEASE_SECONDS=60`, увеличивает `send_count` до вызова провайдера (не более `NOTIFICATION_MAX_SEND_ATTEMPTS=2`), планирует retry с задержкой не меньше `max(retry_after, NOTIFICATION_PROVIDER_RETRY_DELAY_MS)` и после исчерпания лимита запускает следующий канал из `payload.channel_order`. Ответ `403` переводит привязку Telegram в `blocked` и запускает fallback. Активных попыток одновременно не более двух. Старые очереди `oms4.email.send`, `.retry`, `.dlq` и воркер `app.email_worker` не изменены.

Фоновый реконсилер (`app/reconciler.py`, интервал `NOTIFICATION_RECONCILER_INTERVAL_SECONDS=30`) переопубликовывает зависшие `queued`-попытки старше `NOTIFICATION_REQUEUE_AFTER_SECONDS=60`, возвращает в очередь `sending` с истёкшей арендой при `send_count<2`, переводит такие попытки при `send_count=2` в `failed/send_ambiguous` с fallback, истекает уведомления по `expires_at`, отменяет `queued`-попытки любых нетерминальных уведомлений после `expires_at`, очищает сохранённые capability URL по сроку хранения и удаляет окна `offer_link_rate_limits` старше `OFFER_LINK_RATE_LIMIT_RETENTION_SECONDS`.

### Трекинговые ссылки

Публичные backend-маршруты (через gateway `/v1/offer-links`):

| Метод | Backend path | Назначение |
| --- | --- | --- |
| GET | `/offer-links/{token}` | Зафиксировать `first_clicked_at`, проверить IP- и token-лимиты, вернуть `302` на capability URL с параметром `track=<token>` |
| POST | `/offer-links/{token}/confirm` | Идемпотентно записать `confirmed_at` и пересчитать атрибуцию в пределах `NOTIFICATION_ATTRIBUTION_GRACE_SECONDS=300` |

Каждая попытка получает случайный токен (`secrets.token_urlsafe(32)`). В базе хранятся только SHA-256 токена `tracking_token_hash` и шифрованный токен `tracking_token_encrypted` под ключом `OFFER_URL_ENCRYPTION_KEY`; для попыток, созданных до миграции 004, сохранён fallback на детерминированный HMAC-токен от `attempt_id`. Лимит `OFFER_LINK_RATE_LIMIT_PER_MINUTE=60` применяется независимо к SHA-256 нормализованного IP и к хешу токена в одной транзакции через `offer_link_rate_limits`; окно фиксированное на 60 секунд от первого запроса (`window_started_at`), при превышении возвращается `429 offer_link_rate_limited` с `Retry-After`. `Location`, токен и capability URL не логируются: access-лог Uvicorn включён, а фильтр `RedactOfferLinkAccessFilter` заменяет сегмент токена в `/offer-links/<token>` на `<redacted>`.

### Статистика и суточный пересчёт

Формулы `app/stats.py`: окно `NOTIFICATION_STATS_WINDOW_DAYS=90` по `sent_at`, `response_rate = responded_count / delivered_count`, `median_response_seconds` через `percentile_cont(0.5)`, `speed_score = 1 / (1 + median_response_seconds / 3600)`, `score = 0.6 * response_rate + 0.4 * speed_score`; `response_rate` и `speed_score` округляются до четырёх знаков до подстановки в `score`, затем `score` округляется до четырёх знаков. Это даёт пример из постановки `0.7028`. Пока у канала меньше `NOTIFICATION_STATS_MIN_SAMPLE=3` доставок, в API показывается нейтральная оценка `0.5`, но запасной канал выбирается по правилу сбора статистики (`delivered_count`, `last_backup_at`, `sort_order`, `code`), а после набора — по `score` последнего суточного снимка.

Пересчёт выполняет CronJob `oms4-channel-stats-recalc` (`OMS4/k8s/cronjob-channel-stats.yaml`) в 04:00 UTC с `concurrencyPolicy: Forbid`, `startingDeadlineSeconds: 3600`, `backoffLimit: 1`. Процесс `python -m app.stats` берёт PostgreSQL advisory lock, выбирает строки с `calculated_at IS NULL` или датой UTC раньше текущей, обрабатывает пачки `NOTIFICATION_STATS_RECALC_BATCH=100` с `FOR UPDATE SKIP LOCKED` в отдельных коротких транзакциях. Доставка, ответ, подтверждение перехода и `people.merged` только помечают строки `calculated_at = NULL`; до следующего запуска ранжирование и API используют предыдущий снимок.

### Настройки и секреты

| Переменная | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `KAFKA_OFFER_TOPIC` | `operations.offer.v1` | Топик событий оффера |
| `KAFKA_OFFER_GROUP_ID` | `oms4.offers` | Consumer group OMS4 |
| `KAFKA_OFFER_AUTO_OFFSET_RESET` | `earliest` | Начальная позиция группы |
| `OFFER_CONSUMER_MAX_ATTEMPTS` | `3` | Попытки обработки gap до problem event |
| `OFFER_URL_ENCRYPTION_KEY` | пусто (fallback на `NOTIFICATION_ENCRYPTION_KEY`) | AES-GCM ключ capability URL и токена трекинга |
| `OFFER_URL_ENCRYPTION_KEY_PREVIOUS` | пусто | Предыдущий ключ для расшифровки при ротации |
| `OFFER_URL_RETENTION_DAYS` | `7` | Хранение URL после `expires_at` |
| `OFFER_LINK_BASE_URL` | `https://api.oms.test` | База трекинговой ссылки в сообщении |
| `OFFER_LINK_RATE_LIMIT_PER_MINUTE` | `60` | Лимит GET ссылки по IP и токену |
| `OFFER_LINK_RATE_LIMIT_RETENTION_SECONDS` | `3600` | Удаление старых окон `offer_link_rate_limits` |
| `NOTIFICATION_SEND_LEASE_SECONDS` | `60` | Аренда отправки |
| `NOTIFICATION_MAX_SEND_ATTEMPTS` | `2` | Максимум обращений к провайдеру на попытку |
| `NOTIFICATION_PROVIDER_MAX_RETRIES` | `1` | Максимум retry провайдера |
| `NOTIFICATION_PROVIDER_RETRY_DELAY_MS` | `30000` | Минимальная задержка retry |
| `NOTIFICATION_ATTRIBUTION_GRACE_SECONDS` | `300` | Окно пересчёта атрибуции после ответа |
| `NOTIFICATION_RECONCILER_INTERVAL_SECONDS` | `30` | Интервал реконсилера |
| `NOTIFICATION_REQUEUE_AFTER_SECONDS` | `60` | Возраст `queued` для переопубликации |
| `OMS5_INTERNAL_BASE_URL` | `http://oms5.oms.svc.cluster.local` | Внутренний endpoint OMS5 |
| `OMS4_DELIVERY_REQUEST_TIMEOUT_SECONDS` | `5` | Timeout запросов к OMS1/OMS5 |

Secret `oms4-secret` должен содержать `OFFER_URL_ENCRYPTION_KEY` (32 байта в base64) и при ротации `OFFER_URL_ENCRYPTION_KEY_PREVIOUS`. Пример манифеста секрета — `k8s/secret.yaml`. Метрики `/metrics`: `oms4_notification_attempt_total`, `oms4_notification_send_latency_seconds`, `oms4_offer_notification_failed_total`, `oms4_offer_response_unattributed_total`, `oms4_channel_binding_total`, `oms4_telegram_webhook_lag_seconds`, `oms4_stats_lag_seconds`, `oms4_offer_link_rate_limited_total`.

### Отклонения и уточнения реализации

- Канальные воркеры развёрнуты двумя Deployment'ами `oms4-channel-worker-email` и `oms4-channel-worker-telegram` вместо одного `oms4-channel-worker` с `CHANNEL_CODE`; оба запускают `python -m app.channel_worker`.
- Вместо `basic_nack(requeue=false)` воркер публикует команду в retry/DLQ-очередь и подтверждает исходное сообщение `basic_ack`; поведение доставки и dead-letter эквивалентно.
- Лимит ссылки использует фиксированное окно 60 секунд от `window_started_at`, а не скользящее окно по журналу запросов.
- `record_attempt_sent` сохраняет факт `sent` и `provider_message_id`, если провайдер принял сообщение после истечения аренды; при активной чужой аренде результат игнорируется как `lease_lost`.
- Consumer оффера, channel-воркеры, реконсилер и `python -m app.stats` при standalone-запуске выполняют нужные миграции; миграция `004_offer_delivery.sql` защищена PostgreSQL advisory lock.
- Shutdown API использует общий бюджет 25 секунд на все фоновые потоки, а не отдельный таймаут на каждый поток.

### Тесты

Unit- и интеграционные тесты запускаются из каталога `OMS4`:

```powershell
..\.venv\Scripts\python.exe -m pytest tests -q
```

Интеграционные тесты требуют PostgreSQL через `DATABASE_URL`; без него они пропускаются. E2E-проверки включаются отдельно и поднимают реальные PostgreSQL, Kafka, RabbitMQ, SMTP MailHog и fake OMS1/OMS5/Telegram:

```powershell
$env:OMS4_E2E_DOCKER = "1"
..\.venv\Scripts\python.exe -m pytest tests\e2e\test_offer_delivery_docker.py -v

$env:OMS4_E2E_KIND = "1"
..\.venv\Scripts\python.exe -m pytest tests\e2e\test_offer_delivery_kind.py -v
```

Kind-проверка собирает и загружает `oms4:latest` в кластер `oms-cluster`, применяет манифесты OMS4, временно поднимает fake-deps для OMS5 delivery-link и Telegram, проверяет полный поток, ссылки, атрибуцию, отмену, статистику и отсутствие токенов в логах, затем удаляет временные ресурсы и восстанавливает ConfigMap/Secret.

# OMS4 backlog

- Добавить авторизацию через OMS1 для email API и внутренних команд.
- Обрабатывать события OMS5 по offers, assignments и timesheets и отправлять соответствующие шаблонные письма.
- Заменить in-memory dedup `operations.shift.status_changed` (`processed_shift_status_events` в `app/main.py`) на persistent inbox по `event_id`; после подключения шаблонов повторная доставка после рестарта приведет к повторным письмам. Закрывается задачей `OMS-ADMIN-0001`.
- Добавить мониторинг RabbitMQ queues, retry и DLQ, включая процедуру ручного requeue.
- Добавить MVP email template codes: shift_offer, shift_offer_accepted, shift_offer_lost, shift_assignment_confirmed, shift_assignment_cancelled, shift_absence_review_required, shift_reminder, timesheet_required, report_ready.
- Добавить SMS, push и Telegram после стабилизации email-канала.
- Расширить `GET /metrics` после `OMS-ADMIN-0001` и `OMS-ADMIN-0002`: метрики email worker, RabbitMQ consumer и HTTP latency. Endpoint и scrape-аннотации Prometheus появляются в задаче `OMS-ADMIN-0001`, метрики problem event worker, relay и reaper входят в `OMS-ADMIN-0002`.
- Развивать audit-события problem events после `INFRA-OPS-0005`: дополнительные поля и долгосрочный архив больше 30 дней. `correlation_id` и `trace_id` входят в схему версии 1 и producer `audit_outbox` задачи `OMS-ADMIN-0001`; audit-релей входит в `OMS-ADMIN-0002`, topic `oms.audit.v1` и consumer входят в `INFRA-OPS-0005`.

# ОТИ. Практическая № 2. Вариант 1

**Задача:** сохранить историю владельцев и статусов банковских счетов при изменениях в операционной PostgreSQL.

В репозитории две связанные части:

1. **Целевая архитектура** CDC → Kafka → Spark Structured Streaming → Iceberg (MinIO + Lakekeeper) → Trino; представлена в `architecture.drawio` и `architecture.png`. Это архитектурное проектирование, стек целиком не развёрнут.
2. **Учебная проверка** с Docker Compose: PostgreSQL (источник), Kafka, Debezium, Python consumer и PostgreSQL с историей SCD Type 2. Это облегчённая демонстрация принципа; она **не** записывает данные в Iceberg.

Основной отчёт: [`отчет.md`](отчет.md).

**Для первого запуска** (из папки проекта, на чистом стенде):

```powershell
docker compose up -d --build
docker compose ps
Invoke-RestMethod -Method Post -Uri http://localhost:8083/connectors -ContentType 'application/json' -InFile './connectors/postgres-accounts.json'
docker compose logs --tail=30 history-worker
```

Если коннектор уже зарегистрирован, повторно создавать его не нужно. Проверить его состояние можно запросом `GET http://localhost:8083/connectors/bank-accounts-cdc/status`.

Не размещайте реальные банковские данные и настоящие пароли. Все данные и пароль `demo_password` – только для локальной учебной среды.

**Доказательства запуска:** скриншоты первоначального запуска и дополнительной проверки retry находятся в папке [`screenshots`](screenshots/) и встроены в [`отчет.md`](отчет.md).

**Проверка отказа (07.12.2026):** таблица истории была заблокирована, два обновления счёта 103 ожидали обработки. После снятия блокировки обе версии записались по порядку, LAG вернулся к нулю. При исчерпании попыток потребитель перезапускается без подтверждения проблемного offset. Подробности – в разделе 4 отчёта.

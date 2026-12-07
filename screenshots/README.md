# Скриншоты реального запуска

Скриншоты получены в Docker Desktop и PowerShell 22.11.2026:

- `01-compose.jpg` – работа контейнеров в Docker Desktop;
- `02-connector.jpg` – состояние `RUNNING` коннектора Debezium;
- `03-history.jpg` – три исторические версии счёта 101 (имена владельцев и даты отображаются корректно);
- `04-worker-log.jpg` – удаление счёта 102, число текущих версий и логи history-worker.
- `05-retry-before.jpg` – состояние до блокировки;
- `06-retry-error.jpg` – повторные попытки записи;
- `07-offset-during-error.jpg` – два неподтверждённых события;
- `08a-retry-restart.jpg` – исчерпание попыток и перезапуск;
- `08-retry-success.jpg` – успешное подтверждение обоих событий;
- `09-retry-history.jpg` – три исторические версии;
- `09a-retry-final-offset.jpg` – итоговый LAG = 0.

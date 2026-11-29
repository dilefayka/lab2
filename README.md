# Практическая №2 — вариант 1: CDC → SCD → Lakehouse («ЛучЭнерго»)

PostgreSQL `billing` → Debezium (unwrap SMT) → Kafka → **Python-лендер** (микробатч → Iceberg `bronze.cdc_log`)
→ **scd-builder** (Trino `MERGE` → Iceberg `silver.*_hist`, SCD2 + SCD1) → Trino: запросы «на дату».
Каталог Iceberg — Lakekeeper, файлы — SeaweedFS (S3).

- Отчёт: [report.md](report.md)
- Схема: [architecture.drawio](architecture.drawio) ([PNG](architecture.png))

## Запуск

```bash
docker compose up -d --build     # стенд (первый раз собирается образ lab2-v1-pipeline)
./run_demo.sh                    # snapshot → 3 волны изменений → запросы → replay-тест, выводы в docs/out/
docker compose down              # остановить (с удалением данных: down -v)
```

| Папка | Что внутри |
|---|---|
| `source/` | схема `billing` + seed, три волны изменений (февраль / март / апрель 2026) |
| `cdc/` | конфиг Debezium-коннектора, warehouse Lakekeeper, `bootstrap.sh` |
| `lander/` | `lander.py` (Kafka → bronze), Dockerfile, зависимости |
| `scd/` | `scd_builder.py` (генерация MERGE для Trino), `scd_config.py` (какой атрибут SCD1 / SCD2) |
| `sql/` | история, запросы «на дату», проверки качества, обслуживание Iceberg |
| `trino/`, `storage/` | конфиг Trino и каталога `lake`, ключи SeaweedFS S3 |
| `docs/` | `docker ps`, выводы запросов, логи |

UI: Kafka UI :8095 · Kafka Connect :8084 · Trino :8090 · Lakekeeper :8182 · SeaweedFS S3 :8334 / filer :8889 · PostgreSQL :5452

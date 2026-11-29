#!/usr/bin/env bash
# Одноразовая инициализация (сервис `bootstrap`): warehouse в Lakekeeper + регистрация Debezium-коннектора.
set -euo pipefail
LK=http://lakekeeper:8181
KC=http://kafka-connect:8083

echo "[bootstrap] Lakekeeper bootstrap (если уже сделан — ошибка, это ок)"
curl -s -X POST "$LK/management/v1/bootstrap" -H 'Content-Type: application/json' \
     -d '{"accept-terms-of-use": true}' || true; echo

if curl -sf "$LK/catalog/v1/config?warehouse=energo_wh" >/dev/null; then
  echo "[bootstrap] warehouse energo_wh уже есть"
else
  echo "[bootstrap] создаю warehouse energo_wh → s3://energo-lake/iceberg (SeaweedFS)"
  curl -sf -X POST "$LK/management/v1/warehouse" -H 'Content-Type: application/json' \
       -d @/cdc/warehouse.json; echo
fi

echo "[bootstrap] Debezium: PUT конфигурации коннектора energo-billing-cdc (идемпотентно)"
curl -sf -X PUT "$KC/connectors/energo-billing-cdc/config" -H 'Content-Type: application/json' \
     -d @/cdc/energo-connector.json; echo
for i in $(seq 1 20); do
  st=$(curl -s "$KC/connectors/energo-billing-cdc/status" || true)
  echo "$st" | grep -q '"state":"RUNNING"' && echo "$st" | grep -q 'tasks":\[{"id":0,"state":"RUNNING"' && { echo "$st"; break; }
  sleep 3
done
echo "[bootstrap] done"

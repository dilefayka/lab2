#!/usr/bin/env bash
# Сквозной прогон: стенд → snapshot → 3 волны изменений → SCD2 → запросы «на дату» → replay-тест.
# Все выводы складываются в docs/out/.
set -euo pipefail
cd "$(dirname "$0")"
OUT=docs/out; mkdir -p "$OUT"
WAIT=${WAIT:-45}   # лендер (≤10 с) + scd-builder (каждые 20 с) + запас

trino_sql() { docker compose exec -T trino trino --output-format ALIGNED -f "/sql/$1"; }
trino_q()   { docker compose exec -T trino trino --output-format ALIGNED --execute "$1"; }
psql_f()    { docker compose exec -T pg-billing psql -U billing_app -d billing -v ON_ERROR_STOP=1 -f "/changes/$1"; }

echo "== 1. поднимаем стенд"; docker compose up -d --wait 2>&1 | tail -3 || true
echo "== 2. ждём snapshot (op=r) в silver"; sleep "$WAIT"
trino_sql 01_history.sql > "$OUT/10_after_snapshot.txt"

for wave in 10_changes_feb 20_changes_mar 30_changes_apr; do
  echo "== волна $wave"; psql_f "$wave.sql"; sleep "$WAIT"
done

echo "== 3. история, запросы на дату, проверки"
trino_sql 01_history.sql > "$OUT/20_history.txt"
trino_sql 02_as_of.sql   > "$OUT/30_as_of.txt"
trino_sql 03_checks.sql  > "$OUT/40_checks_before_replay.txt"

echo "== 4. replay-тест: сбрасываем offset-ы лендера в начало → все события придут в bronze второй раз"
docker compose stop lander; sleep 15   # ждём, пока группа станет пустой (session timeout)
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --group energo-lander --reset-offsets --to-earliest --all-topics --execute | tee "$OUT/50_replay_reset.txt"
docker compose start lander; sleep "$WAIT"
trino_sql 03_checks.sql > "$OUT/51_checks_after_replay.txt"
trino_q "SELECT 'account_hist' t, count(*) FROM lake.silver.account_hist UNION ALL
         SELECT 'subscriber_hist', count(*) FROM lake.silver.subscriber_hist UNION ALL
         SELECT 'request_hist', count(*) FROM lake.silver.request_hist" > "$OUT/52_counts_after_replay.txt"

echo "== 5. артефакты для отчёта"
docker compose logs lander      --no-log-prefix > "$OUT/60_lander.log" 2>&1
docker compose logs scd-builder --no-log-prefix > "$OUT/61_scd_builder.log" 2>&1
curl -s localhost:8084/connectors/energo-billing-cdc/status > "$OUT/62_connector_status.json"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list > "$OUT/63_topics.txt"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic energo.billing.personal_accounts --from-beginning --max-messages 3 --property print.key=true \
  > "$OUT/64_kafka_sample.txt" 2>/dev/null || true
docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}' > docs/docker_ps.txt
docker compose ps -a > docs/docker_compose_ps.txt
docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' > docs/docker_stats.txt
echo "готово → $OUT"

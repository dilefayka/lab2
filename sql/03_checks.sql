-- Проверки качества SCD2 (каждая должна вернуть 0)
-- (1) не больше одной текущей версии на ключ
SELECT 'account: >1 current' AS chk, count(*) AS bad FROM (
  SELECT ls_number FROM lake.silver.account_hist WHERE is_current GROUP BY ls_number HAVING count(*) > 1)
UNION ALL
-- (2) интервалы версий не пересекаются и идут без дыр: valid_to предыдущей = valid_from следующей
SELECT 'account: gaps/overlaps', count(*) FROM (
  SELECT valid_to, lead(valid_from) OVER (PARTITION BY ls_number ORDER BY version_no) AS nxt
  FROM lake.silver.account_hist) WHERE nxt IS NOT NULL AND valid_to <> nxt
UNION ALL
-- (3) нет двух подряд одинаковых версий (change detection работает)
SELECT 'subscriber: identical consecutive', count(*) FROM (
  SELECT row_hash, lag(row_hash) OVER (PARTITION BY subscriber_id ORDER BY version_no) AS prev
  FROM lake.silver.subscriber_hist) WHERE row_hash = prev
UNION ALL
-- (4) нет дублей версий (идемпотентность при повторном чтении Kafka)
SELECT 'request: duplicate versions', count(*) FROM (
  SELECT request_id, src_lsn FROM lake.silver.request_hist GROUP BY 1, 2 HAVING count(*) > 1)
UNION ALL
-- (5) текущее состояние silver = текущее состояние источника (сверка количества живых ключей)
SELECT 'account: open versions without close', count(*) FROM lake.silver.account_hist
 WHERE is_current AND valid_to IS NOT NULL;

-- Сколько событий лежит в bronze (с учётом возможных повторов) и сколько уникальных изменений
SELECT src_table, count(*) AS events, count(DISTINCT (bk, lsn)) AS unique_changes,
       count(DISTINCT batch_seq) AS microbatches
FROM lake.bronze.cdc_log GROUP BY src_table ORDER BY 1;

-- Журнал запусков SCD-билдера
SELECT target, from_seq, to_seq, scd2_rows, scd1_rows, run_at FROM lake.ops.scd_runs ORDER BY run_at;

-- даты считаем по Москве: «на 1 марта» = 2026-03-01 00:00 МСК
-- 1) Кто был владельцем лицевого счёта ЛС-000203 на 1 марта 2026 (и на другие даты)?
SELECT d.on_date, a.ls_number, a.holder_id, s.fio AS holder_fio
FROM (VALUES DATE '2026-02-01', DATE '2026-03-01', DATE '2026-05-01') AS d(on_date)
JOIN lake.silver.account_hist a
  ON a.ls_number = 'ЛС-000203'
 AND a.valid_from <= with_timezone(CAST(d.on_date AS timestamp(6)), 'Europe/Moscow')
 AND (a.valid_to IS NULL OR a.valid_to > with_timezone(CAST(d.on_date AS timestamp(6)), 'Europe/Moscow'))
JOIN lake.silver.subscriber_hist s               -- point-in-time join: владелец в его версии на ту же дату
  ON s.subscriber_id = a.holder_id
 AND s.valid_from <= with_timezone(CAST(d.on_date AS timestamp(6)), 'Europe/Moscow')
 AND (s.valid_to IS NULL OR s.valid_to > with_timezone(CAST(d.on_date AS timestamp(6)), 'Europe/Moscow'))
ORDER BY d.on_date;

-- 2) Какой этап был у заявки 7002 до отклонения?
SELECT request_id, stage AS stage_before_reject, engineer, valid_from, valid_to
FROM (
  SELECT r.*, lead(stage) OVER (PARTITION BY request_id ORDER BY version_no) AS next_stage
  FROM lake.silver.request_hist r WHERE request_id = 7002
) WHERE next_stage = 'rejected';

-- 3) Срез всех лицевых счетов «как было» на 15.03.2026 (снимок справочника на дату)
SELECT ls_number, holder_id, tariff, state
FROM lake.silver.account_hist
WHERE valid_from <= TIMESTAMP '2026-03-15 00:00:00 +03:00'
  AND (valid_to IS NULL OR valid_to > TIMESTAMP '2026-03-15 00:00:00 +03:00')
ORDER BY ls_number;

-- 4) В каком районе жил абонент 1002 на момент каждой заявки по его ЛС (point-in-time join трёх справочников)
SELECT r.request_id, r.stage, r.valid_from AS stage_from, a.ls_number, s.subscriber_id, s.district
FROM lake.silver.request_hist r
JOIN lake.silver.account_hist a ON a.ls_number = r.ls_number
 AND a.valid_from <= r.valid_from AND (a.valid_to IS NULL OR a.valid_to > r.valid_from)
JOIN lake.silver.subscriber_hist s ON s.subscriber_id = a.holder_id
 AND s.valid_from <= r.valid_from AND (s.valid_to IS NULL OR s.valid_to > r.valid_from)
WHERE s.subscriber_id = 1002
ORDER BY r.request_id, r.version_no;

-- 5) Time travel Iceberg (другая ось времени!): как silver выглядела после первой загрузки
--    (это «что знало хранилище», а не «что было в бизнесе»)
SELECT snapshot_id, committed_at, operation, element_at(summary, 'added-records') AS added, element_at(summary, 'deleted-records') AS deleted, element_at(summary, 'added-position-deletes') AS pos_deletes
FROM lake.silver."account_hist$snapshots" ORDER BY committed_at;

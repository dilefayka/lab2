"""SCD-билдер: bronze.cdc_log (сырой журнал CDC) → silver.*_hist (SCD Type 2 + Type 1) средствами Trino.

Каждые SCD_INTERVAL секунд для каждой таблицы-справочника:
  1. берём новый диапазон микробатчей (last_batch_seq, max_batch_seq] из bronze;
  2. MERGE #1 (SCD2) — одним атомарным коммитом Iceberg:
       - dedup: одно и то же изменение (ключ + LSN) учитываем один раз, даже если лендер записал его дважды;
       - LSN-guard: события с LSN ≤ уже применённого для ключа пропускаем → повторный прогон безопасен;
       - change detection: сравниваем хеш SCD2-атрибутов с предыдущим состоянием
         (текущая версия в silver или предыдущее событие того же ключа в этой же пачке);
       - закрываем текущую версию (valid_to, close_reason) и вставляем новые версии;
         несколько изменений ключа в одной пачке → цепочка версий, порядок по LSN;
  3. MERGE #2 (SCD1) — последнее значение SCD1-атрибутов переписываем во всех версиях ключа;
  4. сдвигаем watermark в ops.scd_watermark и пишем журнал запуска в ops.scd_runs.
Падение между шагами 2–4 → при следующем запуске диапазон повторится, а guard не даст задвоить версии.
"""
from __future__ import annotations

import os
import time

import trino

from scd_config import TABLES

CAT = "lake"
BRONZE = f"{CAT}.bronze.cdc_log"
INTERVAL = float(os.getenv("SCD_INTERVAL", "20"))

TECH_COLS = {
    "version_no": "integer",
    "valid_from": "timestamp(6) with time zone",   # бизнес-время начала версии (changed_at)
    "valid_to": "timestamp(6) with time zone",     # NULL = версия открыта
    "is_current": "boolean",
    "close_reason": "varchar",                     # changed / deleted / NULL
    "row_hash": "varchar",                         # sha256 SCD2-атрибутов
    "src_op": "varchar",
    "src_lsn": "bigint",
    "closed_lsn": "bigint",
    "scd1_lsn": "bigint",
    "recorded_at": "timestamp(6) with time zone",  # когда изменение закоммичено в источнике
    "loaded_at": "timestamp(6) with time zone",    # когда версия попала в Lakehouse
}


def conn():
    return trino.dbapi.connect(host=os.getenv("TRINO_HOST", "trino"), port=int(os.getenv("TRINO_PORT", "8080")),
                               user="scd_builder", catalog=CAT)


def run(cur, sql: str):
    cur.execute(sql)
    rows = cur.fetchall()
    return rows


def ddl(cur):
    run(cur, f"CREATE SCHEMA IF NOT EXISTS {CAT}.silver")
    run(cur, f"CREATE SCHEMA IF NOT EXISTS {CAT}.ops")
    for cfg in TABLES.values():
        cols = ",\n  ".join(f"{c} {t}" for c, t in {**cfg["cols"], **TECH_COLS}.items())
        run(cur, f"""CREATE TABLE IF NOT EXISTS {CAT}.silver.{cfg['target']} (\n  {cols}\n)
                     WITH (format = 'PARQUET', format_version = 2, sorted_by = ARRAY['{cfg['key']}'])""")
    run(cur, f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.scd_watermark (
                   target varchar, last_batch_seq bigint, updated_at timestamp(6) with time zone)
                 WITH (format_version = 2)""")
    run(cur, f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.scd_runs (
                   target varchar, from_seq bigint, to_seq bigint, scd2_rows bigint, scd1_rows bigint,
                   run_at timestamp(6) with time zone)
                 WITH (format_version = 2)""")


def extract(col: str, typ: str) -> str:
    return f"CAST(json_extract_scalar(payload, '$.{col}') AS {typ})"


def scd2_merge(src: str, cfg: dict, lo: int, hi: int) -> str:
    key, ktype, cols = cfg["key"], cfg["cols"][cfg["key"]], cfg["cols"]
    tgt = f"{CAT}.silver.{cfg['target']}"
    attrs = [c for c in cols if c != key]
    attr_sel = ",\n           ".join(f"{extract(c, t)} AS {c}" for c, t in cols.items())
    h = "to_hex(sha256(to_utf8(concat_ws('|', " + ", ".join(
        f"coalesce(CAST({c} AS varchar), '∅')" for c in cfg["scd2"]) + "))))"
    w = f"PARTITION BY {key} ORDER BY lsn"
    a = ", ".join(attrs)
    ins_cols = [key, *attrs, *TECH_COLS]
    return f"""
MERGE INTO {tgt} t
USING (
  WITH ev AS (
    SELECT {attr_sel},
           op, lsn, src_ts,
           from_iso8601_timestamp(json_extract_scalar(payload, '$.changed_at')) AS eff_ts,
           row_number() OVER (PARTITION BY bk, lsn ORDER BY kafka_offset) AS dup_rn
    FROM {BRONZE}
    WHERE src_table = '{src}' AND batch_seq > {lo} AND batch_seq <= {hi}
  ),
  guard AS (
    SELECT {key}, max(greatest(src_lsn, coalesce(closed_lsn, 0))) AS max_lsn, max(version_no) AS max_ver
    FROM {tgt} GROUP BY {key}
  ),
  cur AS (SELECT {key}, row_hash AS cur_hash FROM {tgt} WHERE is_current),
  fresh AS (
    SELECT e.*, {h} AS h
    FROM ev e LEFT JOIN guard g ON e.{key} = g.{key}
    WHERE e.dup_rn = 1 AND e.lsn > coalesce(g.max_lsn, -1)
  ),
  seq AS (
    SELECT f.*, lag(h) OVER ({w}) AS prev_h, lag(op) OVER ({w}) AS prev_op, row_number() OVER ({w}) AS rn
    FROM fresh f
  ),
  sig AS (
    SELECT s.*, coalesce(g.max_ver, 0) AS max_ver, (c.{key} IS NOT NULL) AS has_cur
    FROM seq s
    LEFT JOIN cur c   ON s.{key} = c.{key}
    LEFT JOIN guard g ON s.{key} = g.{key}
    WHERE CASE
            WHEN s.op = 'd'      THEN (CASE WHEN s.rn = 1 THEN c.{key} IS NOT NULL ELSE s.prev_op <> 'd' END)
            WHEN s.rn = 1        THEN c.cur_hash IS NULL OR c.cur_hash <> s.h
            WHEN s.prev_op = 'd' THEN true
            ELSE s.prev_h <> s.h
          END
  ),
  ver AS (
    SELECT g.*,
           CASE WHEN op = 'd' THEN src_ts ELSE eff_ts END AS change_ts,
           lead(CASE WHEN op = 'd' THEN src_ts ELSE eff_ts END) OVER ({w}) AS next_ts,
           lead(op)  OVER ({w}) AS next_op,
           lead(lsn) OVER ({w}) AS next_lsn,
           row_number() OVER ({w}) AS k_rn,
           sum(CASE WHEN op <> 'd' THEN 1 ELSE 0 END) OVER ({w} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ins_no
    FROM sig g
  )
  -- (а) строки-«закрывашки»: первое значимое событие ключа закрывает его текущую версию
  SELECT {key} AS merge_key, {key}, {a},
         CAST(NULL AS integer) AS version_no, change_ts AS valid_from, CAST(NULL AS timestamp(6) with time zone) AS valid_to,
         false AS is_current, CASE WHEN op = 'd' THEN 'deleted' ELSE 'changed' END AS close_reason,
         h AS row_hash, op AS src_op, lsn AS src_lsn, CAST(NULL AS bigint) AS closed_lsn, lsn AS scd1_lsn,
         src_ts AS recorded_at
  FROM ver WHERE k_rn = 1 AND has_cur
  UNION ALL
  -- (б) новые версии: каждое значимое не-delete событие
  SELECT CAST(NULL AS {ktype}) AS merge_key, {key}, {a},
         CAST(max_ver + ins_no AS integer), eff_ts, next_ts,
         next_ts IS NULL, CASE next_op WHEN 'd' THEN 'deleted' WHEN 'u' THEN 'changed' WHEN 'c' THEN 'changed' END,
         h, op, lsn, next_lsn, lsn, src_ts
  FROM ver WHERE op <> 'd'
) s
ON t.{key} = s.merge_key AND t.is_current
WHEN MATCHED THEN UPDATE SET
     valid_to = s.valid_from, is_current = false, close_reason = s.close_reason, closed_lsn = s.src_lsn
WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT ({", ".join(ins_cols)})
     VALUES ({", ".join("current_timestamp(6)" if c == "loaded_at" else f"s.{c}" for c in ins_cols)})
"""


def scd1_merge(src: str, cfg: dict, lo: int, hi: int) -> str | None:
    if not cfg["scd1"]:
        return None
    key, cols, tgt = cfg["key"], cfg["cols"], f"{CAT}.silver.{cfg['target']}"
    sel = ", ".join(f"{extract(c, cols[c])} AS {c}" for c in [key, *cfg["scd1"]])
    diff = " OR ".join(f"t.{c} IS DISTINCT FROM s.{c}" for c in cfg["scd1"])
    sets = ", ".join(f"{c} = s.{c}" for c in cfg["scd1"])
    return f"""
MERGE INTO {tgt} t
USING (
  SELECT * FROM (
    SELECT {sel}, lsn, row_number() OVER (PARTITION BY bk ORDER BY lsn DESC) AS rn
    FROM {BRONZE}
    WHERE src_table = '{src}' AND op <> 'd' AND batch_seq > {lo} AND batch_seq <= {hi}
  ) WHERE rn = 1
) s
ON t.{key} = s.{key}
WHEN MATCHED AND s.lsn > coalesce(t.scd1_lsn, -1) AND ({diff})
THEN UPDATE SET {sets}, scd1_lsn = s.lsn
"""


def process(cur, src: str, cfg: dict):
    tgt = cfg["target"]
    wm = run(cur, f"SELECT max(last_batch_seq) FROM {CAT}.ops.scd_watermark WHERE target = '{tgt}'")[0][0] or 0
    hi = run(cur, f"SELECT max(batch_seq) FROM {BRONZE} WHERE src_table = '{src}' AND batch_seq > {wm}")[0][0]
    if hi is None:
        return
    n2 = run(cur, scd2_merge(src, cfg, wm, hi))[0][0]
    q1 = scd1_merge(src, cfg, wm, hi)
    n1 = run(cur, q1)[0][0] if q1 else 0
    run(cur, f"""MERGE INTO {CAT}.ops.scd_watermark w
                 USING (SELECT '{tgt}' AS target, CAST({hi} AS bigint) AS seq) s ON w.target = s.target
                 WHEN MATCHED THEN UPDATE SET last_batch_seq = s.seq, updated_at = current_timestamp(6)
                 WHEN NOT MATCHED THEN INSERT VALUES (s.target, s.seq, current_timestamp(6))""")
    run(cur, f"INSERT INTO {CAT}.ops.scd_runs VALUES ('{tgt}', {wm}, {hi}, {n2}, {n1}, current_timestamp(6))")
    print(f"[scd] {tgt}: batches ({wm}, {hi}] → scd2 rows={n2}, scd1 rows={n1}", flush=True)


def main():
    while True:
        try:
            c = conn().cursor()
            run(c, f"SELECT count(*) FROM {BRONZE}")
            break
        except Exception as e:  # noqa: BLE001
            print(f"[scd] waiting for trino/bronze: {str(e)[:160]}", flush=True)
            time.sleep(5)
    ddl(c)
    print(f"[scd] ready, interval {INTERVAL}s", flush=True)
    once = os.getenv("SCD_ONCE") == "1"
    while True:
        for src, cfg in TABLES.items():
            try:
                process(c, src, cfg)
            except Exception as e:  # noqa: BLE001
                print(f"[scd] {cfg['target']} FAILED: {e}", flush=True)
        if once:
            break
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()

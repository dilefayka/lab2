"""CDC-лендер: Kafka (топики Debezium energo.billing.*) → Iceberg bronze.cdc_log.

Задача лендера — только «приземлить» журнал изменений как есть, без бизнес-логики (append-only).
SCD собирается следующим шагом в Trino (scd_builder.py) — это ELT, а не ETL.

Режим — микробатч:
    копим события, пока не наберётся BATCH_MAX_EVENTS или не пройдёт BATCH_MAX_SECONDS,
    затем ОДИН commit в Iceberg (= один snapshot) и только ПОСЛЕ него commit offset-ов в Kafka.
Падение между коммитами → пачка будет прочитана ещё раз (at-least-once).
Дубли не страшны: в bronze у каждого события есть (topic, partition, offset, lsn),
а scd_builder отбрасывает повторы (dedup + LSN-guard) → effectively-once в silver.
"""
from __future__ import annotations

import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import pyarrow as pa
from kafka import KafkaConsumer
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (BooleanType, IntegerType, LongType, NestedField, StringType,
                             TimestamptzType)

from scd_config import TABLES

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_PATTERN = os.getenv("TOPIC_PATTERN", r"^energo\.billing\..*")
GROUP_ID = os.getenv("GROUP_ID", "energo-lander")
BATCH_MAX_EVENTS = int(os.getenv("BATCH_MAX_EVENTS", "500"))
BATCH_MAX_SECONDS = float(os.getenv("BATCH_MAX_SECONDS", "10"))
BRONZE = "bronze.cdc_log"

BRONZE_SCHEMA = Schema(
    NestedField(1, "src_table", StringType()),
    NestedField(2, "op", StringType()),             # r / c / u / d
    NestedField(3, "bk", StringType()),             # бизнес-ключ строки (строкой — универсально для всех таблиц)
    NestedField(4, "lsn", LongType()),              # позиция в WAL → порядок изменений
    NestedField(5, "tx_id", LongType()),
    NestedField(6, "src_ts", TimestamptzType()),    # время коммита в источнике (source.ts_ms)
    NestedField(7, "is_deleted", BooleanType()),
    NestedField(8, "payload", StringType()),        # строка целиком, JSON
    NestedField(9, "kafka_topic", StringType()),
    NestedField(10, "kafka_partition", IntegerType()),
    NestedField(11, "kafka_offset", LongType()),
    NestedField(12, "batch_seq", LongType()),       # номер микробатча (монотонный) → watermark для scd_builder
    NestedField(13, "landed_at", TimestamptzType()),
)

ARROW_SCHEMA = pa.schema([
    ("src_table", pa.string()), ("op", pa.string()), ("bk", pa.string()), ("lsn", pa.int64()),
    ("tx_id", pa.int64()), ("src_ts", pa.timestamp("us", tz="UTC")), ("is_deleted", pa.bool_()),
    ("payload", pa.string()), ("kafka_topic", pa.string()), ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()), ("batch_seq", pa.int64()), ("landed_at", pa.timestamp("us", tz="UTC")),
])


def catalog():
    return load_catalog("lake", **{
        "type": "rest",
        "uri": os.getenv("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog"),
        "warehouse": os.getenv("ICEBERG_WAREHOUSE", "energo_wh"),
        "s3.endpoint": os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        "s3.access-key-id": os.getenv("S3_KEY", "energo_s3"),
        "s3.secret-access-key": os.getenv("S3_SECRET", "energo_s3_secret"),
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
    })


def ensure_bronze(cat):
    for ns in ("bronze", "silver", "ops"):
        try:
            cat.create_namespace(ns)
        except NamespaceAlreadyExistsError:
            pass
    try:
        return cat.load_table(BRONZE)
    except NoSuchTableError:
        spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(),
                                            name="src_table"))
        print(f"[lander] create {BRONZE}", flush=True)
        return cat.create_table(BRONZE, schema=BRONZE_SCHEMA, partition_spec=spec,
                                properties={"format-version": "2", "write.parquet.compression-codec": "zstd"})


def to_row(msg, batch_seq: int, landed_at: datetime) -> dict | None:
    v = msg.value
    if v is None:                                   # tombstone (на всякий случай: в коннекторе они выключены)
        return None
    table = v.get("__table") or msg.topic.rsplit(".", 1)[-1]
    if table not in TABLES:
        return None
    key_col = TABLES[table]["key"]
    business = {k: val for k, val in v.items() if not k.startswith("__")}
    return dict(
        src_table=table, op=v.get("__op"), bk=str(business.get(key_col)),
        lsn=v.get("__lsn"), tx_id=v.get("__txId"),
        src_ts=datetime.fromtimestamp(v["__source_ts_ms"] / 1000, tz=timezone.utc),
        is_deleted=str(v.get("__deleted", "false")).lower() == "true",
        payload=json.dumps(business, ensure_ascii=False),
        kafka_topic=msg.topic, kafka_partition=msg.partition, kafka_offset=msg.offset,
        batch_seq=batch_seq, landed_at=landed_at,
    )


def main():
    cat = None
    while cat is None:                              # ждём каталог
        try:
            cat = catalog(); table = ensure_bronze(cat)
        except Exception as e:                      # noqa: BLE001
            print(f"[lander] catalog not ready: {e}", flush=True); cat = None; time.sleep(5)

    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP, group_id=GROUP_ID,
        enable_auto_commit=False, auto_offset_reset="earliest",
        metadata_max_age_ms=5000,                   # быстро подхватываем новые топики Debezium
        value_deserializer=lambda b: json.loads(b) if b else None,
    )
    consumer.subscribe(pattern=TOPIC_PATTERN)

    def shutdown(*_):                               # docker stop → SIGTERM: выходим из группы сразу,
        consumer.close(autocommit=False)            # незакоммиченная пачка просто перечитается
        print("[lander] stopped, consumer closed", flush=True)
        sys.exit(0)
    signal.signal(signal.SIGTERM, shutdown)
    print(f"[lander] subscribed {TOPIC_PATTERN}, batch ≤{BATCH_MAX_EVENTS} ev / {BATCH_MAX_SECONDS}s", flush=True)

    buf, started = [], time.monotonic()
    while True:
        polled = consumer.poll(timeout_ms=1000, max_records=BATCH_MAX_EVENTS)
        for records in polled.values():
            buf.extend(records)
        full = len(buf) >= BATCH_MAX_EVENTS
        due = buf and time.monotonic() - started >= BATCH_MAX_SECONDS
        if not (full or due):
            if not buf:
                started = time.monotonic()
            continue

        batch_seq = time.time_ns() // 1000          # монотонный id микробатча (мкс)
        landed_at = datetime.now(timezone.utc)
        rows = [r for r in (to_row(m, batch_seq, landed_at) for m in buf) if r]
        if rows:
            table.append(pa.Table.from_pylist(rows, schema=ARROW_SCHEMA))   # 1 микробатч = 1 snapshot
        consumer.commit()                           # offset-ы — только после успешной записи в Iceberg
        by_table = {}
        for r in rows:
            by_table[r["src_table"]] = by_table.get(r["src_table"], 0) + 1
        print(f"[lander] batch {batch_seq}: {len(rows)} events {by_table} → {BRONZE}, offsets committed", flush=True)
        buf, started = [], time.monotonic()


if __name__ == "__main__":
    main()

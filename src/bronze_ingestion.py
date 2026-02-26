"""
Bronze Layer Ingestion - AWS Glue Job (PySpark + Iceberg)

API'den veri çekip S3 üzerinde Iceberg tablo formatında (Parquet) bronze katmana yazar.
Glue Data Catalog, Iceberg catalog olarak kullanılır.

Çalışma modları (--run_mode parametresi):
  seed        : Tabloyu sıfırdan oluşturur, 90 günlük sahte veriyi yazar.
  incremental : Geç gelen veriler + düzeltmeler (update/correction) simüle eder.
                Mevcut tabloya append-only yazar.
"""

import sys
import random
from datetime import datetime, timedelta

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

args = getResolvedOptions(
    sys.argv, ["JOB_NAME", "database_name", "table_name", "s3_bucket", "run_mode"]
)
RUN_MODE = args["run_mode"]  # "seed" veya "incremental"

# ── Spark Session (Iceberg desteği Glue 4.0+ ile built-in gelir) ──
spark = (
    SparkSession.builder
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue_catalog.warehouse", f"s3://{args['s3_bucket']}/")
    .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .getOrCreate()
)

glue_context = GlueContext(spark.sparkContext)
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# ── Iceberg tablo referansı ──
DATABASE = args["database_name"]
TABLE = args["table_name"]
FULL_TABLE = f"glue_catalog.{DATABASE}.{TABLE}"

# ── Tablo şeması (her iki modda da aynı) ──
TABLE_DDL = f"""
    CREATE TABLE {FULL_TABLE} (
        event_id        STRING,
        event_type      STRING,
        user_id         STRING,
        user_name       STRING,
        product_id      STRING,
        product_name    STRING,
        category        STRING,
        quantity         INT,
        unit_price      DOUBLE,
        total_amount    DOUBLE,
        currency        STRING,
        status          STRING,
        source_system   STRING,
        _cdc_operation  STRING      COMMENT 'INSERT, UPDATE veya DELETE',
        event_timestamp TIMESTAMP,
        ingested_at     TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (days(ingested_at))
    TBLPROPERTIES (
        'format-version' = '2',
        'write.format.default' = 'parquet'
    )
"""

# ============================================================
# Ortak sabitler
# ============================================================
EVENT_TYPES = ["purchase", "refund", "page_view", "add_to_cart", "checkout", "wishlist"]
STATUSES = ["success", "pending", "failed", "cancelled"]
CURRENCIES = ["USD", "EUR", "TRY", "GBP"]
SOURCE_SYSTEMS = ["web", "mobile_ios", "mobile_android", "api", "pos"]

USERS = [(f"user_{i:04d}", f"User {i}") for i in range(1, 201)]

PRODUCTS = [
    ("prod_001", "Laptop",          "electronics", 999.99),
    ("prod_002", "Wireless Mouse",  "electronics",  29.99),
    ("prod_003", "USB-C Hub",       "electronics",  49.99),
    ("prod_004", "Running Shoes",   "sports",       89.99),
    ("prod_005", "Yoga Mat",        "sports",       24.99),
    ("prod_006", "T-Shirt",         "clothing",     19.99),
    ("prod_007", "Winter Jacket",   "clothing",    149.99),
    ("prod_008", "Coffee Maker",    "home",         79.99),
    ("prod_009", "Desk Lamp",       "home",         34.99),
    ("prod_010", "Novel Book",      "books",        14.99),
    ("prod_011", "Protein Bar",     "food",          3.99),
    ("prod_012", "Face Cream",      "beauty",       22.99),
    ("prod_013", "Headphones",      "electronics", 199.99),
    ("prod_014", "Backpack",        "sports",       59.99),
    ("prod_015", "Board Game",      "toys",         39.99),
]

SCHEMA = StructType([
    StructField("event_id",        StringType(),    False),
    StructField("event_type",      StringType(),    False),
    StructField("user_id",         StringType(),    False),
    StructField("user_name",       StringType(),    False),
    StructField("product_id",      StringType(),    False),
    StructField("product_name",    StringType(),    False),
    StructField("category",        StringType(),    False),
    StructField("quantity",        IntegerType(),   False),
    StructField("unit_price",      DoubleType(),    False),
    StructField("total_amount",    DoubleType(),    False),
    StructField("currency",        StringType(),    False),
    StructField("status",          StringType(),    False),
    StructField("source_system",   StringType(),    False),
    StructField("_cdc_operation",  StringType(),    False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("ingested_at",     TimestampType(), False),
])

NOW = datetime(2026, 2, 26, 23, 59, 59)


def _make_event(event_id, event_type, user, product, quantity, status,
                currency, source, cdc_op, event_ts, ingested_at):
    """Tek bir event tuple'ı üretir."""
    user_id, user_name = user
    prod_id, prod_name, category, base_price = product
    unit_price = round(base_price * random.uniform(0.85, 1.15), 2)
    total_amount = round(unit_price * quantity, 2)
    return (
        event_id, event_type, user_id, user_name,
        prod_id, prod_name, category,
        quantity, unit_price, total_amount,
        currency, status, source,
        cdc_op, event_ts, ingested_at,
    )


# ============================================================
# SEED MODE — 90 gün, ~10.000 INSERT kaydı
# ============================================================
def run_seed():
    spark.sql(f"CREATE DATABASE IF NOT EXISTS glue_catalog.{DATABASE}")
    spark.sql(f"DROP TABLE IF EXISTS {FULL_TABLE}")
    spark.sql(TABLE_DDL)

    random.seed(42)
    data = []
    event_counter = 0

    for day_offset in range(90, 0, -1):
        base_date = NOW - timedelta(days=day_offset)
        num_records = random.randint(80, 150)

        for _ in range(num_records):
            event_counter += 1
            event_ts = base_date.replace(
                hour=random.randint(0, 23),
                minute=random.randint(0, 59),
                second=random.randint(0, 59),
            )
            ingest_delay = timedelta(seconds=random.randint(0, 10800))
            ingested_at = event_ts + ingest_delay

            data.append(_make_event(
                event_id=f"evt_{event_counter:06d}",
                event_type=random.choice(EVENT_TYPES),
                user=random.choice(USERS),
                product=random.choice(PRODUCTS),
                quantity=random.randint(1, 5),
                status=random.choices(STATUSES, weights=[70, 15, 10, 5])[0],
                currency=random.choice(CURRENCIES),
                source=random.choice(SOURCE_SYSTEMS),
                cdc_op="INSERT",
                event_ts=event_ts,
                ingested_at=ingested_at,
            ))

    df = spark.createDataFrame(data, SCHEMA)
    df.writeTo(FULL_TABLE).append()
    print(f"✓ SEED: {len(data)} INSERT kaydı yazıldı ({len(set(r[14].date() for r in data))} farklı gün)")


# ============================================================
# INCREMENTAL MODE — Geç gelen veri + düzeltmeler simüle eder
# ============================================================
def run_incremental():
    spark.sql(f"CREATE DATABASE IF NOT EXISTS glue_catalog.{DATABASE}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {FULL_TABLE} " + TABLE_DDL.split(FULL_TABLE, 1)[1])

    random.seed()  # her çalıştırmada farklı sonuç
    ingestion_time = datetime.now()
    data = []

    # ── 1) Geç gelen veriler (late arriving) ──────────────────
    #    30-75 gün öncesine ait event'ler bugün geldi
    num_late = random.randint(20, 50)
    for i in range(num_late):
        days_ago = random.randint(30, 75)
        event_ts = (NOW - timedelta(days=days_ago)).replace(
            hour=random.randint(0, 23),
            minute=random.randint(0, 59),
            second=random.randint(0, 59),
        )
        data.append(_make_event(
            event_id=f"evt_late_{ingestion_time.strftime('%H%M%S')}_{i:04d}",
            event_type=random.choice(EVENT_TYPES),
            user=random.choice(USERS),
            product=random.choice(PRODUCTS),
            quantity=random.randint(1, 5),
            status=random.choices(STATUSES, weights=[70, 15, 10, 5])[0],
            currency=random.choice(CURRENCIES),
            source=random.choice(SOURCE_SYSTEMS),
            cdc_op="INSERT",
            event_ts=event_ts,
            ingested_at=ingestion_time,       # bugün ingest edildi
        ))

    # ── 2) Düzeltmeler (corrections / updates) ────────────────
    #    Mevcut event_id'lerin quantity / total_amount değişti
    num_updates = random.randint(10, 30)
    existing_ids_df = spark.sql(
        f"SELECT DISTINCT event_id FROM {FULL_TABLE} "
        f"WHERE _cdc_operation = 'INSERT' ORDER BY event_id LIMIT 500"
    )
    existing_ids = [row.event_id for row in existing_ids_df.collect()]

    if existing_ids:
        update_ids = random.sample(existing_ids, min(num_updates, len(existing_ids)))
        for eid in update_ids:
            # Orijinal kaydı oku
            original = spark.sql(
                f"SELECT * FROM {FULL_TABLE} WHERE event_id = '{eid}' "
                f"ORDER BY ingested_at DESC LIMIT 1"
            ).collect()[0]

            new_qty = max(1, original.quantity + random.randint(-2, 3))
            product = next(
                (p for p in PRODUCTS if p[0] == original.product_id),
                PRODUCTS[0],
            )
            new_unit = round(product[3] * random.uniform(0.85, 1.15), 2)

            data.append((
                eid,
                original.event_type,
                original.user_id,
                original.user_name,
                original.product_id,
                original.product_name,
                original.category,
                new_qty,
                new_unit,
                round(new_unit * new_qty, 2),
                original.currency,
                original.status,
                original.source_system,
                "UPDATE",                      # CDC operation
                original.event_timestamp,
                ingestion_time,                # yeni ingest zamanı
            ))

    # ── 3) Bugünün yeni event'leri ────────────────────────────
    num_today = random.randint(80, 150)
    for i in range(num_today):
        event_ts = ingestion_time.replace(
            hour=random.randint(0, ingestion_time.hour),
            minute=random.randint(0, 59),
            second=random.randint(0, 59),
        )
        data.append(_make_event(
            event_id=f"evt_inc_{ingestion_time.strftime('%H%M%S')}_{i:04d}",
            event_type=random.choice(EVENT_TYPES),
            user=random.choice(USERS),
            product=random.choice(PRODUCTS),
            quantity=random.randint(1, 5),
            status=random.choices(STATUSES, weights=[70, 15, 10, 5])[0],
            currency=random.choice(CURRENCIES),
            source=random.choice(SOURCE_SYSTEMS),
            cdc_op="INSERT",
            event_ts=event_ts,
            ingested_at=ingestion_time,
        ))

    df = spark.createDataFrame(data, SCHEMA)
    df.writeTo(FULL_TABLE).append()

    n_inserts = sum(1 for r in data if r[13] == "INSERT")
    n_updates = sum(1 for r in data if r[13] == "UPDATE")
    print(f"✓ INCREMENTAL: {len(data)} kayıt yazıldı "
          f"({n_inserts} INSERT, {n_updates} UPDATE)")


# ============================================================
# Ana akış
# ============================================================
if RUN_MODE == "seed":
    run_seed()
elif RUN_MODE == "incremental":
    run_incremental()
else:
    raise ValueError(f"Geçersiz run_mode: '{RUN_MODE}'. 'seed' veya 'incremental' olmalı.")

job.commit()

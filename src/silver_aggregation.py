"""
Silver Layer — Deduplicated Staging (PySpark + Iceberg)

Bronze'daki append-only ham veriyi okur, event_id bazında en güncel kaydı tutar.
Bronze'da bir event_id için birden fazla satır olabilir (INSERT + UPDATE).
Silver'da her event_id için sadece 1 satır olur (en son ingested_at).
_cdc_operation = 'DELETE' olan event'ler silver'dan silinir.

Incremental strateji:
  1. Silver tablosundaki MAX(silver_updated_at) → high watermark
  2. Bronze'dan sadece watermark sonrası ingest edilen delta'yı oku
  3. Delta içinde event_id bazlı dedup (en son ingested_at)
  4. MERGE INTO: INSERT → ekle, UPDATE → güncelle, DELETE → sil
  5. İlk çalıştırmada (tablo boş) tüm bronze'u işler (full backfill)
"""

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "bronze_database",
        "bronze_table",
        "silver_database",
        "silver_table",
        "silver_s3_bucket",
    ],
)

# ── Spark Session ──
spark = (
    SparkSession.builder
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue_catalog.warehouse", f"s3://{args['silver_s3_bucket']}/")
    .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .getOrCreate()
)

glue_context = GlueContext(spark.sparkContext)
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# ── Referanslar ──
BRONZE_DB = args["bronze_database"]
BRONZE_TABLE = args["bronze_table"]
BRONZE_FULL = f"glue_catalog.{BRONZE_DB}.{BRONZE_TABLE}"

SILVER_DB = args["silver_database"]
SILVER_TABLE = args["silver_table"]
SILVER_FULL = f"glue_catalog.{SILVER_DB}.{SILVER_TABLE}"

# ── Silver veritabanı ve tablo oluştur ──
spark.sql(f"CREATE DATABASE IF NOT EXISTS glue_catalog.{SILVER_DB}")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_FULL} (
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
        event_timestamp TIMESTAMP,
        silver_updated_at TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (days(event_timestamp), days(silver_updated_at))
    TBLPROPERTIES (
        'format-version' = '2',
        'write.format.default' = 'parquet'
    )
""")

# ── Sort order (dosya içi sıralama — partition üretmez, pruning'i iyileştirir) ──
# Idempotent — tablo zaten varsa mevcut sort order'ı tekrar set eder, zarar vermez.
spark.sql(f"ALTER TABLE {SILVER_FULL} WRITE ORDERED BY (event_id, event_type)")

# ============================================================
# 1. High Watermark — son işlenen zamandamga
# ============================================================
watermark_row = spark.sql(
    f"SELECT MAX(silver_updated_at) AS wm FROM {SILVER_FULL}"
).collect()[0]

watermark = watermark_row.wm

if watermark is None:
    print("İlk çalıştırma tespit edildi → Full backfill yapılacak")
    mode = "full"
else:
    print(f"High watermark: {watermark} → Incremental mod")
    mode = "incremental"

# ============================================================
# 2. Bronze'dan delta oku (veya full)
# ============================================================
if mode == "full":
    delta_df = spark.sql(f"SELECT * FROM {BRONZE_FULL}")
else:
    delta_df = spark.sql(f"""
        SELECT * FROM {BRONZE_FULL}
        WHERE ingested_at > TIMESTAMP '{watermark}'
    """)

delta_count = delta_df.count()
print(f"Delta kayıt sayısı: {delta_count}")

if delta_count > 0:
    # ============================================================
    # 3. Deduplicate — aynı event_id için en son ingested_at olanı al
    # ============================================================
    delta_df.createOrReplaceTempView("bronze_delta")

    deduped_df = spark.sql("""
        SELECT
            event_id,
            event_type,
            user_id,
            user_name,
            product_id,
            product_name,
            category,
            quantity,
            unit_price,
            total_amount,
            currency,
            status,
            source_system,
            _cdc_operation,
            event_timestamp,
            ingested_at,
            current_timestamp() AS silver_updated_at
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY event_id
                       ORDER BY ingested_at DESC
                   ) AS _rn
            FROM bronze_delta
        )
        WHERE _rn = 1
    """)
    deduped_df.createOrReplaceTempView("silver_incoming")

    dedup_count = deduped_df.count()
    n_deletes = deduped_df.filter("_cdc_operation = 'DELETE'").count()
    n_upserts = dedup_count - n_deletes
    print(f"Deduplicate sonrası: {dedup_count} unique event ({n_upserts} upsert, {n_deletes} delete)")

    # ============================================================
    # 4. MERGE INTO — upsert + delete
    # ============================================================
    spark.sql(f"""
        MERGE INTO {SILVER_FULL} AS target
        USING silver_incoming AS source
        ON target.event_id = source.event_id

        WHEN MATCHED AND source._cdc_operation = 'DELETE' THEN
            DELETE

        WHEN MATCHED THEN
            UPDATE SET
                target.event_type       = source.event_type,
                target.user_id          = source.user_id,
                target.user_name        = source.user_name,
                target.product_id       = source.product_id,
                target.product_name     = source.product_name,
                target.category         = source.category,
                target.quantity          = source.quantity,
                target.unit_price       = source.unit_price,
                target.total_amount     = source.total_amount,
                target.currency         = source.currency,
                target.status           = source.status,
                target.source_system    = source.source_system,
                target.event_timestamp  = source.event_timestamp,
                target.silver_updated_at = source.silver_updated_at

        WHEN NOT MATCHED AND source._cdc_operation != 'DELETE' THEN
            INSERT (
                event_id, event_type, user_id, user_name,
                product_id, product_name, category,
                quantity, unit_price, total_amount,
                currency, status, source_system,
                event_timestamp, silver_updated_at
            )
            VALUES (
                source.event_id, source.event_type, source.user_id, source.user_name,
                source.product_id, source.product_name, source.category,
                source.quantity, source.unit_price, source.total_amount,
                source.currency, source.status, source.source_system,
                source.event_timestamp, source.silver_updated_at
            )
    """)

    print(f"✓ Silver MERGE tamamlandı: {n_upserts} upsert, {n_deletes} delete → {SILVER_FULL}")

else:
    print("Yeni veri yok, iş tamamlandı.")

job.commit()

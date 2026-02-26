"""
Gold Layer — Daily Summary (PySpark + Iceberg)

Silver'daki deduplicated event verilerinden günlük özet üretir:
  - event_date: event günü
  - ct_event: o gündeki event sayısı
  - sum_quantity: toplam quantity
  - sum_total_amount: toplam tutar

Incremental strateji:
  1. Gold tablosundaki MAX(gold_updated_at) → high watermark
  2. Silver'dan sadece watermark sonrası güncellenen kayıtları oku
  3. Etkilenen event_date'leri tespit et
  4. Sadece O günler için silver'dan aggregation yap
  5. MERGE INTO ile gold'u güncelle
  6. İlk çalıştırmada (tablo boş) tüm silver'ı işler (full backfill)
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
        "silver_database",
        "silver_table",
        "gold_database",
        "gold_table",
        "gold_s3_bucket",
    ],
)

# ── Spark Session ──
spark = (
    SparkSession.builder
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue_catalog.warehouse", f"s3://{args['gold_s3_bucket']}/")
    .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .getOrCreate()
)

glue_context = GlueContext(spark.sparkContext)
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# ── Referanslar ──
SILVER_DB = args["silver_database"]
SILVER_TABLE = args["silver_table"]
SILVER_FULL = f"glue_catalog.{SILVER_DB}.{SILVER_TABLE}"

GOLD_DB = args["gold_database"]
GOLD_TABLE = args["gold_table"]
GOLD_FULL = f"glue_catalog.{GOLD_DB}.{GOLD_TABLE}"

# ── Gold veritabanı ve tablo oluştur ──
spark.sql(f"CREATE DATABASE IF NOT EXISTS glue_catalog.{GOLD_DB}")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {GOLD_FULL} (
        event_date          DATE,
        ct_event            BIGINT,
        sum_quantity        BIGINT,
        sum_total_amount    DOUBLE,
        gold_updated_at     TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES (
        'format-version' = '2',
        'write.format.default' = 'parquet'
    )
""")

# ============================================================
# 1. High Watermark
# ============================================================
watermark_row = spark.sql(
    f"SELECT MAX(gold_updated_at) AS wm FROM {GOLD_FULL}"
).collect()[0]

watermark = watermark_row.wm

if watermark is None:
    print("İlk çalıştırma → Full backfill")
    mode = "full"
else:
    print(f"High watermark: {watermark} → Incremental mod")
    mode = "incremental"

# ============================================================
# 2. Etkilenen günleri bul
# ============================================================
if mode == "full":
    # Tüm günler etkilenmiş say
    affected_dates_df = spark.sql(f"""
        SELECT DISTINCT DATE(event_timestamp) AS affected_date
        FROM {SILVER_FULL}
    """)
else:
    # Sadece watermark'tan sonra güncellenen event'lerin günleri
    affected_dates_df = spark.sql(f"""
        SELECT DISTINCT DATE(event_timestamp) AS affected_date
        FROM {SILVER_FULL}
        WHERE silver_updated_at > TIMESTAMP '{watermark}'
    """)

affected_dates = [row.affected_date for row in affected_dates_df.collect()]
print(f"Etkilenen gün sayısı: {len(affected_dates)}")

if len(affected_dates) == 0:
    print("Değişiklik yok, iş tamamlandı.")
    job.commit()
else:
    # ============================================================
    # 3. Sadece etkilenen günler için aggregation
    # ============================================================
    dates_str = ", ".join([f"DATE '{d}'" for d in affected_dates])

    agg_df = spark.sql(f"""
        SELECT
            DATE(event_timestamp)   AS event_date,
            COUNT(event_id)         AS ct_event,
            SUM(quantity)           AS sum_quantity,
            SUM(total_amount)       AS sum_total_amount,
            current_timestamp()     AS gold_updated_at
        FROM {SILVER_FULL}
        WHERE DATE(event_timestamp) IN ({dates_str})
        GROUP BY DATE(event_timestamp)
        ORDER BY event_date
    """)

    agg_df.show(100, truncate=False)
    total_rows = agg_df.count()
    print(f"Aggregation: {total_rows} gün hesaplandı")

    # ============================================================
    # 4. MERGE INTO — upsert (sadece etkilenen günler)
    # ============================================================
    agg_df.createOrReplaceTempView("gold_incoming")

    spark.sql(f"""
        MERGE INTO {GOLD_FULL} AS target
        USING gold_incoming AS source
        ON target.event_date = source.event_date
        WHEN MATCHED THEN
            UPDATE SET
                target.ct_event         = source.ct_event,
                target.sum_quantity     = source.sum_quantity,
                target.sum_total_amount = source.sum_total_amount,
                target.gold_updated_at  = source.gold_updated_at
        WHEN NOT MATCHED THEN
            INSERT (event_date, ct_event, sum_quantity, sum_total_amount, gold_updated_at)
            VALUES (source.event_date, source.ct_event, source.sum_quantity,
                    source.sum_total_amount, source.gold_updated_at)
    """)

    print(f"✓ {total_rows} gün Gold tablosuna MERGE edildi: {GOLD_FULL}")
    job.commit()

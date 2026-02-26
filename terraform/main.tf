# ============================================================
# S3 Buckets
# ============================================================
resource "aws_s3_bucket" "data_lake_buckets" {
  for_each = toset(["bronze", "silver", "gold"])
  bucket   = "${var.project_name}-${each.key}-${var.environment}"
  force_destroy = true
}

# ============================================================
# Glue Data Catalog — Iceberg veritabanı
# ============================================================
resource "aws_glue_catalog_database" "bronze_db" {
  name = "${replace(var.project_name, "-", "_")}_bronze_${var.environment}"
}

resource "aws_glue_catalog_database" "silver_db" {
  name = "${replace(var.project_name, "-", "_")}_silver_${var.environment}"
}

resource "aws_glue_catalog_database" "gold_db" {
  name = "${replace(var.project_name, "-", "_")}_gold_${var.environment}"
}

# ============================================================
# Glue Job script'lerini S3'e yükle
# ============================================================
resource "aws_s3_object" "bronze_script" {
  bucket = aws_s3_bucket.data_lake_buckets["bronze"].id
  key    = "scripts/bronze_ingestion.py"
  source = "${path.module}/../src/bronze_ingestion.py"
  etag   = filemd5("${path.module}/../src/bronze_ingestion.py")
}

resource "aws_s3_object" "silver_script" {
  bucket = aws_s3_bucket.data_lake_buckets["silver"].id
  key    = "scripts/silver_aggregation.py"
  source = "${path.module}/../src/silver_aggregation.py"
  etag   = filemd5("${path.module}/../src/silver_aggregation.py")
}

resource "aws_s3_object" "gold_script" {
  bucket = aws_s3_bucket.data_lake_buckets["gold"].id
  key    = "scripts/gold_daily_summary.py"
  source = "${path.module}/../src/gold_daily_summary.py"
  etag   = filemd5("${path.module}/../src/gold_daily_summary.py")
}

# ============================================================
# IAM Role — Glue Job için
# ============================================================
resource "aws_iam_role" "glue_role" {
  name = "${var.project_name}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17",
    Statement = [{
      Action    = "sts:AssumeRole",
      Effect    = "Allow",
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy_attachment" "glue_s3" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}

# ============================================================
# Glue Job — Spark + Iceberg (Bronze Ingestion)
# ============================================================
resource "aws_glue_job" "bronze_ingestion" {
  name     = "${var.project_name}-bronze-ingestion"
  role_arn = aws_iam_role.glue_role.arn

  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_object.bronze_script.bucket}/${aws_s3_object.bronze_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                          = "python"
    "--datalake-formats"                      = "iceberg"
    "--conf"                                  = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--database_name"                         = aws_glue_catalog_database.bronze_db.name
    "--table_name"                            = "raw_api_data"
    "--s3_bucket"                             = aws_s3_bucket.data_lake_buckets["bronze"].id
    "--run_mode"                              = "seed"
    "--enable-metrics"                        = "true"
    "--enable-continuous-cloudwatch-log"       = "true"
    "--enable-spark-ui"                       = "true"
    "--spark-event-logs-path"                 = "s3://${aws_s3_bucket.data_lake_buckets["bronze"].id}/spark-logs/"
    "--TempDir"                               = "s3://${aws_s3_bucket.data_lake_buckets["bronze"].id}/tmp/"
  }
}

# ============================================================
# Glue Job — Spark + Iceberg (Silver Aggregation)
# ============================================================
resource "aws_glue_job" "silver_aggregation" {
  name     = "${var.project_name}-silver-aggregation"
  role_arn = aws_iam_role.glue_role.arn

  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_object.silver_script.bucket}/${aws_s3_object.silver_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                          = "python"
    "--datalake-formats"                      = "iceberg"
    "--conf"                                  = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--bronze_database"                       = aws_glue_catalog_database.bronze_db.name
    "--bronze_table"                          = "raw_api_data"
    "--silver_database"                       = aws_glue_catalog_database.silver_db.name
    "--silver_table"                          = "staged_events"
    "--silver_s3_bucket"                      = aws_s3_bucket.data_lake_buckets["silver"].id
    "--enable-metrics"                        = "true"
    "--enable-continuous-cloudwatch-log"       = "true"
    "--enable-spark-ui"                       = "true"
    "--spark-event-logs-path"                 = "s3://${aws_s3_bucket.data_lake_buckets["silver"].id}/spark-logs/"
    "--TempDir"                               = "s3://${aws_s3_bucket.data_lake_buckets["silver"].id}/tmp/"
  }
}

# ============================================================
# Glue Job — Spark + Iceberg (Gold Daily Summary)
# ============================================================
resource "aws_glue_job" "gold_daily_summary" {
  name     = "${var.project_name}-gold-daily-summary"
  role_arn = aws_iam_role.glue_role.arn

  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_object.gold_script.bucket}/${aws_s3_object.gold_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                          = "python"
    "--datalake-formats"                      = "iceberg"
    "--conf"                                  = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--silver_database"                       = aws_glue_catalog_database.silver_db.name
    "--silver_table"                          = "staged_events"
    "--gold_database"                         = aws_glue_catalog_database.gold_db.name
    "--gold_table"                            = "daily_summary"
    "--gold_s3_bucket"                        = aws_s3_bucket.data_lake_buckets["gold"].id
    "--enable-metrics"                        = "true"
    "--enable-continuous-cloudwatch-log"       = "true"
    "--enable-spark-ui"                       = "true"
    "--spark-event-logs-path"                 = "s3://${aws_s3_bucket.data_lake_buckets["gold"].id}/spark-logs/"
    "--TempDir"                               = "s3://${aws_s3_bucket.data_lake_buckets["gold"].id}/tmp/"
  }
}
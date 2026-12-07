data "aws_caller_identity" "current" {}

locals {
  account_id  = data.aws_caller_identity.current.account_id
  name_prefix = "${var.project_name}-${var.environment}"
}

# =============================================================================
# S3 Buckets (Raw, Processed, Athena Query Results)
# =============================================================================

resource "aws_s3_bucket" "raw" {
  bucket        = "${local.name_prefix}-raw-${local.account_id}"
  force_destroy = var.environment != "prod"
}

resource "aws_s3_bucket" "processed" {
  bucket        = "${local.name_prefix}-processed-${local.account_id}"
  force_destroy = var.environment != "prod"
}

resource "aws_s3_bucket" "athena_results" {
  bucket        = "${local.name_prefix}-athena-results-${local.account_id}"
  force_destroy = var.environment != "prod"
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "processed" {
  bucket                  = aws_s3_bucket.processed.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "athena_results" {
  bucket                  = aws_s3_bucket.athena_results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "processed" {
  bucket = aws_s3_bucket.processed.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Lifecycle rule: Archive raw JSON to S3 Glacier after 90 days
resource "aws_s3_bucket_lifecycle_configuration" "raw_lifecycle" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "raw-json-to-glacier-90d"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    transition {
      days          = var.raw_glacier_transition_days
      storage_class = "GLACIER"
    }
  }

  rule {
    id     = "dlq-retention-30d"
    status = "Enabled"

    filter {
      prefix = "dlq/"
    }

    expiration {
      days = 30
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "athena_results_lifecycle" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    id     = "expire-athena-query-results"
    status = "Enabled"

    filter {
      prefix = "results/"
    }

    expiration {
      days = 30
    }
  }
}

# Upload Glue PySpark ETL script to the processed bucket
resource "aws_s3_object" "glue_transform_script" {
  bucket = aws_s3_bucket.processed.id
  key    = "scripts/transform_stocks.py"
  source = "${path.module}/../src/glue/transform_stocks.py"
  etag   = filemd5("${path.module}/../src/glue/transform_stocks.py")
}

# =============================================================================
# IAM Role & Policies for AWS Glue Job and Glue Crawler
# =============================================================================

data "aws_iam_policy_document" "glue_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue_service_role" {
  name               = "${local.name_prefix}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume_role.json
}

resource "aws_iam_role_policy_attachment" "glue_managed_policy" {
  role       = aws_iam_role.glue_service_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_s3_access" {
  statement {
    sid    = "ReadRawStockJson"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.raw.arn,
      "${aws_s3_bucket.raw.arn}/*",
    ]
  }

  statement {
    sid    = "ReadWriteProcessedParquetAndScripts"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.processed.arn,
      "${aws_s3_bucket.processed.arn}/*",
    ]
  }
}

resource "aws_iam_role_policy" "glue_s3_policy" {
  name   = "${local.name_prefix}-glue-s3-policy"
  role   = aws_iam_role.glue_service_role.id
  policy = data.aws_iam_policy_document.glue_s3_access.json
}

# =============================================================================
# AWS Glue Data Catalog Database, Table, Crawler, and ETL Job
# =============================================================================

resource "aws_glue_catalog_database" "stock_market_db" {
  name        = var.glue_database_name
  description = "Stock Market Real-Time Kafka Pipeline Data Catalog"
}

resource "aws_glue_catalog_table" "processed_stocks" {
  name          = var.glue_table_name
  database_name = aws_glue_catalog_database.stock_market_db.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification        = "parquet"
    "parquet.compression" = "SNAPPY"
  }

  partition_keys {
    name = "symbol"
    type = "string"
  }

  partition_keys {
    name = "date"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.processed.bucket}/processed/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "ParquetHiveSerDe"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters = {
        "serialization.format" = "1"
      }
    }

    columns {
      name = "timestamp"
      type = "timestamp"
    }
    columns {
      name = "open"
      type = "double"
    }
    columns {
      name = "high"
      type = "double"
    }
    columns {
      name = "low"
      type = "double"
    }
    columns {
      name = "close"
      type = "double"
    }
    columns {
      name = "volume"
      type = "bigint"
    }
    columns {
      name = "previous_close"
      type = "double"
    }
    columns {
      name = "price_change"
      type = "double"
    }
    columns {
      name = "price_change_pct"
      type = "double"
    }
    columns {
      name = "moving_avg_5min"
      type = "double"
    }
    columns {
      name = "moving_avg_1hour"
      type = "double"
    }
    columns {
      name = "volatility"
      type = "double"
    }
    columns {
      name = "is_spike"
      type = "boolean"
    }
  }
}

resource "aws_glue_crawler" "stock_market_crawler" {
  name          = "${local.name_prefix}-crawler"
  role          = aws_iam_role.glue_service_role.arn
  database_name = aws_glue_catalog_database.stock_market_db.name
  schedule      = var.crawler_schedule

  s3_target {
    path = "s3://${aws_s3_bucket.processed.bucket}/processed/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}

resource "aws_glue_job" "transform_stocks" {
  name              = "${local.name_prefix}-transform-stocks"
  role_arn          = aws_iam_role.glue_service_role.arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 30

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.processed.bucket}/${aws_s3_object.glue_transform_script.key}"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--RAW_S3_PATH"                      = "s3://${aws_s3_bucket.raw.bucket}/raw/"
    "--PROCESSED_S3_PATH"                = "s3://${aws_s3_bucket.processed.bucket}/processed/"
    "--GLUE_CRAWLER_NAME"                = aws_glue_crawler.stock_market_crawler.name
    "--AWS_REGION"                       = var.aws_region
  }
}

# =============================================================================
# Amazon Athena Workgroup
# =============================================================================

resource "aws_athena_workgroup" "stock_market_workgroup" {
  name          = "${local.name_prefix}-workgroup"
  force_destroy = var.environment != "prod"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824 # 1 GB safety cap

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# =============================================================================
# Optional Production Kafka: AWS MSK Serverless (disabled by default to save cost)
# =============================================================================

resource "aws_msk_serverless_cluster" "stock_kafka" {
  count        = var.enable_msk_serverless ? 1 : 0
  cluster_name = "${local.name_prefix}-msk"

  vpc_config {
    subnet_ids         = var.msk_subnet_ids
    security_group_ids = var.msk_security_group_ids
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}

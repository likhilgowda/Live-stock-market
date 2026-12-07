output "raw_bucket_name" {
  description = "Name of the S3 bucket storing raw Kafka JSON batches"
  value       = aws_s3_bucket.raw.bucket
}

output "raw_bucket_arn" {
  description = "ARN of the S3 bucket storing raw Kafka JSON batches"
  value       = aws_s3_bucket.raw.arn
}

output "processed_bucket_name" {
  description = "Name of the S3 bucket storing Glue-transformed Parquet files"
  value       = aws_s3_bucket.processed.bucket
}

output "processed_bucket_arn" {
  description = "ARN of the S3 bucket storing Glue-transformed Parquet files"
  value       = aws_s3_bucket.processed.arn
}

output "athena_results_bucket_name" {
  description = "Name of the S3 bucket storing Athena query results"
  value       = aws_s3_bucket.athena_results.bucket
}

output "athena_results_bucket_arn" {
  description = "ARN of the S3 bucket storing Athena query results"
  value       = aws_s3_bucket.athena_results.arn
}

output "glue_role_arn" {
  description = "IAM Role ARN assumed by the AWS Glue ETL job and crawler"
  value       = aws_iam_role.glue_service_role.arn
}

output "glue_database_name" {
  description = "AWS Glue Data Catalog database name"
  value       = aws_glue_catalog_database.stock_market_db.name
}

output "glue_table_name" {
  description = "AWS Glue Data Catalog table name"
  value       = aws_glue_catalog_table.processed_stocks.name
}

output "glue_job_name" {
  description = "AWS Glue ETL job name"
  value       = aws_glue_job.transform_stocks.name
}

output "glue_crawler_name" {
  description = "AWS Glue Crawler name"
  value       = aws_glue_crawler.stock_market_crawler.name
}

output "athena_workgroup_name" {
  description = "Amazon Athena workgroup name"
  value       = aws_athena_workgroup.stock_market_workgroup.name
}

output "msk_serverless_cluster_arn" {
  description = "Optional MSK Serverless cluster ARN (null when using local Docker Kafka)"
  value       = var.enable_msk_serverless ? aws_msk_serverless_cluster.stock_kafka[0].arn : null
}

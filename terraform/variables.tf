variable "aws_region" {
  description = "AWS region where pipeline resources are provisioned"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project prefix used for naming AWS resources"
  type        = string
  default     = "stock-market-pipeline"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "raw_glacier_transition_days" {
  description = "Number of days before raw JSON objects transition to S3 Glacier"
  type        = number
  default     = 90
}

variable "glue_database_name" {
  description = "AWS Glue Data Catalog database name"
  type        = string
  default     = "stock_market_db"
}

variable "glue_table_name" {
  description = "AWS Glue Data Catalog table name for processed Parquet data"
  type        = string
  default     = "processed_stocks"
}

variable "glue_worker_type" {
  description = "AWS Glue worker type (G.1X or G.2X)"
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of Glue DPUs/workers for the transformation job"
  type        = number
  default     = 2
}

variable "crawler_schedule" {
  description = "Optional cron schedule for the Glue Crawler (UTC). Null = on-demand to avoid hourly charges."
  type        = string
  default     = null
}

variable "enable_msk_serverless" {
  description = "Optional: provision AWS MSK Serverless for production instead of local Docker Kafka"
  type        = bool
  default     = false
}

variable "msk_subnet_ids" {
  description = "Private subnet IDs required only when enable_msk_serverless is true"
  type        = list(string)
  default     = []
}

variable "msk_security_group_ids" {
  description = "Security group IDs required only when enable_msk_serverless is true"
  type        = list(string)
  default     = []
}

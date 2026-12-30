data "aws_caller_identity" "current" {}

# Step 1: validates Snowflake JWT (built-in database exists in every account).
data "snowflake_database" "builtin_snowflake" {
  name = "SNOWFLAKE"
}

locals {
  staging_bucket_name = coalesce(
    var.staging_bucket_name,
    "finnhub-staging-dev-${data.aws_caller_identity.current.account_id}",
  )
}

# Step B: S3 staging + IAM role for Snowflake storage integration (Step C wires trust).
module "aws_s3_iam" {
  source = "../../modules/aws_s3_iam"

  bucket_name                  = local.staging_bucket_name
  lifecycle_expiration_days    = var.staging_lifecycle_expiration_days
  snowflake_storage_aws_iam_user_arn  = var.snowflake_storage_aws_iam_user_arn
  snowflake_storage_aws_external_id   = var.snowflake_storage_aws_external_id

  tags = {
    Environment = "dev"
    Project     = "finnhub-medallion"
  }
}
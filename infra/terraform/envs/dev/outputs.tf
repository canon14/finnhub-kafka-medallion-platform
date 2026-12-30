output "aws_account_id" {
  description = "AWS account Terraform is using (confirm it matches your intended account)."
  value       = data.aws_caller_identity.current.account_id
}

output "aws_caller_arn" {
  description = "IAM principal used for AWS API calls."
  value       = data.aws_caller_identity.current.arn
}

output "snowflake_builtin_database" {
  description = "Should be SNOWFLAKE if Snowflake authentication succeeded."
  value       = data.snowflake_database.builtin_snowflake.name
}

output "staging_bucket_name" {
  description = "S3 bucket for Airflow → Snowflake staging (set AWS_S3_STAGING_BUCKET in .env)."
  value       = module.aws_s3_iam.bucket_id
}

output "staging_s3_url" {
  description = "Allowed location prefix for Snowflake storage integration (Step C)."
  value       = module.aws_s3_iam.staging_s3_url
}

output "snowflake_storage_role_arn" {
  description = "STORAGE_AWS_ROLE_ARN for Snowflake storage integration (Step C)."
  value       = module.aws_s3_iam.snowflake_access_role_arn
}

output "snowflake_s3_trust_configured" {
  description = "Apply again with DESC INTEGRATION values when false."
  value       = module.aws_s3_iam.snowflake_trust_configured
}
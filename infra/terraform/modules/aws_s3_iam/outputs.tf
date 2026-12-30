output "bucket_id" {
  description = "S3 bucket name."
  value       = aws_s3_bucket.staging.id
}

output "bucket_arn" {
  description = "S3 bucket ARN (used in Snowflake ALLOWED_LOCATIONS)."
  value       = aws_s3_bucket.staging.arn
}

output "staging_s3_url" {
  description = "S3 URL prefix for staged files (include in storage integration allowed locations)."
  value       = "s3://${aws_s3_bucket.staging.id}/${var.staging_prefix}"
}

output "snowflake_access_role_arn" {
  description = "IAM role ARN for STORAGE_AWS_ROLE_ARN in Snowflake storage integration."
  value       = aws_iam_role.snowflake_s3_access.arn
}

output "snowflake_access_role_name" {
  description = "IAM role name."
  value       = aws_iam_role.snowflake_s3_access.name
}

output "snowflake_trust_configured" {
  description = "False until STORAGE_AWS_IAM_USER_ARN and EXTERNAL_ID from Snowflake are set on the module."
  # Boolean only; nonsensitive() because the check references sensitive external_id.
  value = nonsensitive(local.snowflake_trust_configured)
}
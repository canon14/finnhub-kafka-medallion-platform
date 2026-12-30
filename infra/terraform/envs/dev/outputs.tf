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
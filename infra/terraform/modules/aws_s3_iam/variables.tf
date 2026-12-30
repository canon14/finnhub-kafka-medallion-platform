variable "bucket_name" {
  description = "Globally unique S3 bucket name for Snowflake staging files."
  type        = string
}

variable "lifecycle_expiration_days" {
  description = "Delete objects under the staging prefix after this many days (cost control)."
  type        = number
  default     = 14

  validation {
    condition     = var.lifecycle_expiration_days >= 1 && var.lifecycle_expiration_days <= 365
    error_message = "Use between 1 and 365 days for dev staging retention."
  }
}

variable "staging_prefix" {
  description = "S3 key prefix for staged files (lifecycle rule applies here)."
  type        = string
  default     = "staging/"
}

variable "snowflake_access_role_name" {
  description = "IAM role name Snowflake assumes via storage integration."
  type        = string
  default     = "finnhub-snowflake-s3-access"
}

variable "snowflake_storage_aws_iam_user_arn" {
  description = <<-EOT
    From DESC STORAGE INTEGRATION ... STORAGE_AWS_IAM_USER_ARN (Step C).
    Leave null on first apply to create the role with a bootstrap trust policy; set after the integration exists.
  EOT
  type        = string
  default     = null
}

variable "snowflake_storage_aws_external_id" {
  description = "From DESC STORAGE INTEGRATION ... STORAGE_AWS_EXTERNAL_ID (Step C). Required together with snowflake_storage_aws_iam_user_arn."
  type        = string
  default     = null
  sensitive   = true
}

variable "tags" {
  description = "Tags applied to supported AWS resources."
  type        = map(string)
  default     = {}
}
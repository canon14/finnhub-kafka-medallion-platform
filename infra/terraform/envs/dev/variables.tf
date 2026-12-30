variable "aws_region" {
  description = "AWS region for S3 and IAM (must match Snowflake storage integration region later)."
  type        = string
  default     = "us-east-2"
}

variable "snowflake_role" {
  description = "Snowflake role Terraform assumes. Use ACCOUNTADMIN for initial dev provisioning only."
  type        = string
  default     = "ACCOUNTADMIN"
}

variable "staging_bucket_name" {
  description = "Globally unique S3 bucket name. Default embeds AWS account id to reduce collisions."
  type        = string
  default     = null
}

variable "staging_lifecycle_expiration_days" {
  description = "Days before staged S3 objects expire (see modules/aws_s3_iam)."
  type        = number
  default     = 14
}

variable "snowflake_storage_aws_iam_user_arn" {
  description = "From DESC STORAGE INTEGRATION after Step C; null on first AWS apply."
  type        = string
  default     = null
}

variable "snowflake_storage_aws_external_id" {
  description = "From DESC STORAGE INTEGRATION after Step C; null on first AWS apply."
  type        = string
  default     = null
  sensitive   = true
}
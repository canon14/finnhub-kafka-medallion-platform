variable "aws_region" {
  description = "AWS region for S3 and IAM (must match Snowflake storage integration region later)."
  type        = string
  default     = "us-east-1"
}

variable "snowflake_role" {
  description = "Snowflake role Terraform assumes. Use ACCOUNTADMIN for initial dev provisioning only."
  type        = string
  default     = "ACCOUNTADMIN"
}
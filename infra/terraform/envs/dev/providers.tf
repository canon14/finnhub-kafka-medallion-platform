# Credentials are never set here — only via environment variables (see README).
# AWS: https://registry.terraform.io/providers/hashicorp/aws/latest/docs#authentication-and-configuration
# Snowflake: https://registry.terraform.io/providers/snowflakedb/snowflake/latest/docs

provider "aws" {
  region = var.aws_region
}

provider "snowflake" {
  authenticator = "SNOWFLAKE_JWT"
  role          = var.snowflake_role

  # Provider v2 gates some data sources behind preview flags (see registry docs).
  preview_features_enabled = ["snowflake_database_datasource"]
}
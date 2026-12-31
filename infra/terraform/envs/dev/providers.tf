# Credentials come from environment variables only (see README). Never put keys in .tf files.
# https://registry.terraform.io/providers/snowflakedb/snowflake/latest/docs

provider "snowflake" {
  authenticator = "SNOWFLAKE_JWT"
  role          = var.snowflake_role
}

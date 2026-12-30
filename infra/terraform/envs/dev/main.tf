# Phase 2 Step 1: read-only checks — no AWS or Snowflake resources are created yet.

data "aws_caller_identity" "current" {}

# Every Snowflake account includes the built-in SNOWFLAKE database; reading it validates JWT auth.
data "snowflake_database" "builtin_snowflake" {
  name = "SNOWFLAKE"
}
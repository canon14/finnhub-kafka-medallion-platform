terraform {
  required_version = ">= 1.5.0"

  # Dev: keep state on this machine (see infra/terraform/README.md).

  required_providers {
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.0"
    }
  }
}

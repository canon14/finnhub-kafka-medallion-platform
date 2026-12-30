terraform {
  required_version = ">= 1.5.0"

  # Dev recommendation: keep state on your machine (see infra/terraform/README.md).
  # Later you can switch to S3 + DynamoDB locking for CI or shared environments.

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.0"
    }
  }
}
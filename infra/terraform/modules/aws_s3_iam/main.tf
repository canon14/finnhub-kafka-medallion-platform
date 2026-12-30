data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

locals {
  common_tags = merge(var.tags, {
    Component = "finnhub-staging"
    ManagedBy = "terraform"
  })

  # After Snowflake storage integration is created (Step C), DESC returns these two values.
  snowflake_trust_configured = (
    var.snowflake_storage_aws_iam_user_arn != null &&
    var.snowflake_storage_aws_external_id != null
  )

  assume_role_policy = local.snowflake_trust_configured ? jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "SnowflakeStorageIntegrationAssumeRole"
      Effect = "Allow"
      Action = "sts:AssumeRole"
      Principal = {
        AWS = var.snowflake_storage_aws_iam_user_arn
      }
      Condition = {
        StringEquals = {
          "sts:ExternalId" = var.snowflake_storage_aws_external_id
        }
      }
    }]
    }) : jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "BootstrapUntilSnowflakeTrustConfigured"
      Effect = "Allow"
      Action = "sts:AssumeRole"
      Principal = {
        AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
      }
    }]
  })
}

resource "aws_s3_bucket" "staging" {
  bucket = var.bucket_name
  tags   = local.common_tags
}

resource "aws_s3_bucket_public_access_block" "staging" {
  bucket = aws_s3_bucket.staging.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "staging" {
  bucket = aws_s3_bucket.staging.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "staging" {
  bucket = aws_s3_bucket.staging.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "staging" {
  bucket = aws_s3_bucket.staging.id

  rule {
    id     = "expire-staging-objects"
    status = "Enabled"

    filter {
      prefix = var.staging_prefix
    }

    expiration {
      days = var.lifecycle_expiration_days
    }

    noncurrent_version_expiration {
      noncurrent_days = var.lifecycle_expiration_days
    }
  }
}

resource "aws_iam_role" "snowflake_s3_access" {
  name               = var.snowflake_access_role_name
  assume_role_policy = local.assume_role_policy
  tags               = local.common_tags
}

resource "aws_iam_role_policy" "snowflake_s3_access" {
  name = "finnhub-snowflake-s3-read"
  role = aws_iam_role.snowflake_s3_access.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ListStagingBucket"
        Effect = "Allow"
        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation",
        ]
        Resource = aws_s3_bucket.staging.arn
        Condition = {
          StringLike = {
            "s3:prefix" = ["${var.staging_prefix}*"]
          }
        }
      },
      {
        Sid    = "ReadStagingObjects"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:GetObjectVersion",
        ]
        Resource = "${aws_s3_bucket.staging.arn}/${var.staging_prefix}*"
      },
    ]
  })
}
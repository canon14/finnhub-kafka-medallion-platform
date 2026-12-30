# aws_s3_iam

Private **S3 staging bucket** and **IAM role** for Snowflake to read staged files via a [storage integration](https://docs.snowflake.com/en/user-guide/data-load-s3-config).

## Resources

| Resource | Purpose |
|----------|---------|
| `aws_s3_bucket` | Private staging; SSE-S3 (AES256) |
| Lifecycle rule | Expires objects under `staging_prefix` (default `staging/`) |
| `aws_s3_bucket_public_access_block` | Block all public access |
| `aws_iam_role` | Assumed by Snowflake (`STORAGE_AWS_ROLE_ARN`) |
| `aws_iam_role_policy` | `ListBucket` + `GetObject` on staging prefix only |

## Snowflake trust (two-step)

Snowflake only reveals `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` **after** you create a storage integration that points at this role. That creates a small chicken-and-egg problem:

1. **Apply this module** with `snowflake_storage_aws_*` left `null` → bucket + role with a **bootstrap** trust policy (your AWS account root only). Snowflake cannot load from S3 yet.
2. **Create storage integration in Snowflake** (Step C) using `snowflake_access_role_arn` and `staging_s3_url` outputs.
3. Run `DESC STORAGE INTEGRATION ...` and set `snowflake_storage_aws_iam_user_arn` + `snowflake_storage_aws_external_id` on this module.
4. **Apply again** → IAM role trust updated for Snowflake.

## Inputs (high-signal)

| Variable | Default | Notes |
|----------|---------|--------|
| `bucket_name` | (required) | Must be globally unique |
| `lifecycle_expiration_days` | `14` | Tune 7–30 for near-zero storage cost |
| `staging_prefix` | `staging/` | Match Airflow/export paths later |
| `snowflake_storage_aws_iam_user_arn` | `null` | From Snowflake `DESC` |
| `snowflake_storage_aws_external_id` | `null` | From Snowflake `DESC` |

## Outputs

Use `snowflake_access_role_arn` and `staging_s3_url` when defining the Snowflake storage integration in Step C.
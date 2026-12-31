# Terraform — Snowflake warehouse

This stack sets up Snowflake **infrastructure only**: warehouse, database, schemas, role, and grants.

Tables, views, stages, and file formats are created later with Flyway, not Terraform. Airflow moves data through those objects.

```text
infra/terraform/
  README.md
  envs/dev/                 ← run Terraform from here
  modules/snowflake_env/    ← warehouse, database, schemas, role, grants
```

State stays local in `envs/dev/` (gitignored). That is enough for solo learning.

## What Terraform creates

| Object | Name |
|--------|------|
| Database | `FINNHUB_DW` |
| Schemas | `BRONZE`, `SILVER`, `GOLD`, `SEMANTIC` |
| Warehouse | `FINNHUB_XSMALL_WH` (X-Small, auto-suspend 60s, auto-resume) |
| Roles | `FINNHUB_RW_ROLE`, `FINNHUB_FLYWAY_ROLE` |

`FINNHUB_RW_ROLE` is the Airflow / pipeline role. `FINNHUB_FLYWAY_ROLE` is the Flyway and GitHub Actions role. Both get schema privileges to create tables, dynamic tables, views, stages, and file formats, plus grants on objects that already exist. Terraform also transfers ownership of existing Flyway objects to `FINNHUB_FLYWAY_ROLE` so that role can run `CREATE OR REPLACE`.

The warehouse starts suspended, so idle cost stays near zero.

## One-time bootstrap (only if `TERRAFORM_SVC` was dropped)

Terraform needs a Snowflake login before it can create anything. If you destroyed users along with the warehouse, run this once in Snowsight as `ACCOUNTADMIN`.

Your RSA key pair is still at `~/.snowflake/finnhub-dev/`. Build the public-key one-liner:

```bash
grep -v 'BEGIN\|END' ~/.snowflake/finnhub-dev/rsa_key.pub | tr -d '\n' | pbcopy
```

```sql
USE ROLE ACCOUNTADMIN;

CREATE USER IF NOT EXISTS TERRAFORM_SVC
  TYPE = SERVICE
  COMMENT = 'Terraform provisioning (dev)';

GRANT ROLE ACCOUNTADMIN TO USER TERRAFORM_SVC;

ALTER USER TERRAFORM_SVC SET RSA_PUBLIC_KEY='paste_public_key_here';
```

If `TERRAFORM_SVC` still exists, skip user creation and only confirm the public key is still attached.

## Find organization + account name

Terraform needs organization name and account name, not the old account locator alone.

In Snowsight run:

```sql
SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME(), CURRENT_ACCOUNT();
```

## Export credentials (never commit these)

```bash
export SNOWFLAKE_ORGANIZATION_NAME="YOUR_ORG"
export SNOWFLAKE_ACCOUNT_NAME="YOUR_ACCOUNT"
export SNOWFLAKE_USER="TERRAFORM_SVC"
export SNOWFLAKE_ROLE="ACCOUNTADMIN"
export SNOWFLAKE_AUTHENTICATOR="SNOWFLAKE_JWT"
export SNOWFLAKE_PRIVATE_KEY="$(cat ~/.snowflake/finnhub-dev/rsa_key.p8)"
unset SNOWFLAKE_PASSWORD SNOWFLAKE_PROFILE
```

JWT auth fails if a password is also present in the environment.

## Plan and apply

```bash
cd infra/terraform/envs/dev
cp terraform.tfvars.example terraform.tfvars   # optional; add your Snowsight username
terraform init
terraform plan
terraform apply
```

After apply, confirm in Snowsight:

```sql
SHOW DATABASES LIKE 'FINNHUB_DW';
SHOW SCHEMAS IN DATABASE FINNHUB_DW;
SHOW WAREHOUSES LIKE 'FINNHUB_XSMALL_WH';
SHOW GRANTS TO ROLE FINNHUB_RW_ROLE;
SHOW GRANTS TO ROLE FINNHUB_FLYWAY_ROLE;
```

## Environment variable cheat sheet

| Variable | Required | Purpose |
|----------|----------|---------|
| `SNOWFLAKE_ORGANIZATION_NAME` | Yes | From `CURRENT_ORGANIZATION_NAME()` |
| `SNOWFLAKE_ACCOUNT_NAME` | Yes | From `CURRENT_ACCOUNT_NAME()` |
| `SNOWFLAKE_USER` | Yes | `TERRAFORM_SVC` |
| `SNOWFLAKE_ROLE` | Yes | `ACCOUNTADMIN` for this first apply |
| `SNOWFLAKE_AUTHENTICATOR` | Yes | `SNOWFLAKE_JWT` |
| `SNOWFLAKE_PRIVATE_KEY` | Yes | PEM contents of `rsa_key.p8` |

## Troubleshooting

### `private_key` conflicts with `password`

Run `unset SNOWFLAKE_PASSWORD SNOWFLAKE_PROFILE` and use JWT env vars only.

### 404 on login

The account locator alone is not enough. Set organization name + account name from the SQL above.

### Role missing in Snowsight

`FINNHUB_RW_ROLE` appears in the UI only after it is granted to your login user. Add that username to `grant_app_role_to_users` in `terraform.tfvars` and apply again.

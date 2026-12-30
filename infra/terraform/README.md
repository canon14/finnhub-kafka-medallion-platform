# Terraform — Phase 2 (cloud infrastructure)

This directory provisions **AWS** (S3 staging + IAM for Snowflake) and **Snowflake** (medallion database objects).  
**Phase 2 Step 1** is only: authenticate providers and prove `terraform plan` works — no buckets or warehouses yet.

Layout (modules appear in later steps):

```text
infra/terraform/
  README.md                 ← you are here
  envs/dev/                 ← run Terraform from here
  modules/aws_s3_iam/       ← Step B (not created yet)
  modules/snowflake_env/    ← Step C (not created yet)
```

## Decision: where Terraform state lives (your question #4)

**Recommendation for now: local state on your Mac** (Terraform default).

| Approach | When to use |
|----------|-------------|
| **Local** (`terraform.tfstate` in `envs/dev/`, gitignored) | Solo dev, first account, learning — **start here** |
| **S3 + DynamoDB lock** | Team, CI/CD, or multiple machines touching the same stack |

Remote state needs an S3 bucket and lock table — usually created by Terraform itself, which is awkward for the very first bootstrap. After Step 1 works, you can migrate state to S3 in a small follow-up if you want.

---

## Part A — AWS (IAM access keys)

### A1. Create an IAM user (AWS Console)

1. Sign in to the [AWS Console](https://console.aws.amazon.com/) as the **root** or an admin user.
2. Open **IAM** → **Users** → **Create user**.
3. Name: e.g. `finnhub-terraform-dev`.
4. **Do not** enable console access unless you want it; programmatic access is enough.
5. **Permissions** (dev learning): attach **AdministratorAccess**  
   (tighten to custom S3/IAM-only policy later).
6. After create: **Security credentials** → **Create access key** → use case **Command Line Interface**.
7. Save **Access key ID** and **Secret access key** once (secret is shown only once).

### A2. Export credentials in your shell (never commit these)

```bash
export AWS_ACCESS_KEY_ID="AKIA..."
export AWS_SECRET_ACCESS_KEY="..."
export AWS_REGION="us-east-1"
export AWS_DEFAULT_REGION="us-east-1"
```

### A3. Sanity check

```bash
aws sts get-caller-identity
```

You should see your **Account** and an **Arn** containing `finnhub-terraform-dev` (or whatever you named the user).

---

## Part B — Snowflake account identifier (UI walkthrough)

The Terraform provider uses **organization name** + **account name** (not the old locator alone).

### B1. Open Snowsight

1. Log in at your Snowflake URL (e.g. `https://<something>.snowflakecomputing.com`).
2. Ensure you are in **Snowsight** (modern UI), not Classic-only.

### B2. Find the account identifier

**Path 1 (common):**

1. Click **Admin** (shield/gear) in the left navigation.
2. Under **Accounts**, open your account / **Account Details**.
3. Find **Account identifier** — it looks like `MYORG-MYACCOUNT` or is shown as:
   - **Organization name** → `MYORG`
   - **Account name** → `MYACCOUNT`

**Path 2 (from the UI footer / help menu):**

1. Click your profile (bottom-left) → **Account** or **Switch account**.
2. Note the **account URL** hostname: often `<account_locator>.<region>.aws` — the locator is *not* what the provider wants if org/account names are available; prefer org + account name from Admin.

**What to export for Terraform:**

```bash
export SNOWFLAKE_ORGANIZATION_NAME="MYORG"    # exact spelling from the UI
export SNOWFLAKE_ACCOUNT_NAME="MYACCOUNT"       # account name, not locator
```

Snowflake account names are often uppercase in the UI; use what Snowflake shows.

### B3. Create a Terraform service user (Worksheets)

Run as **ACCOUNTADMIN** (or your admin role):

```sql
CREATE USER IF NOT EXISTS TERRAFORM_SVC
  TYPE = SERVICE
  COMMENT = 'Terraform provisioning (dev)';
GRANT ROLE ACCOUNTADMIN TO USER TERRAFORM_SVC;
```

For production you would use a narrower role; for empty dev accounts, `ACCOUNTADMIN` keeps Step 1 simple.

```bash
export SNOWFLAKE_USER="TERRAFORM_SVC"
export SNOWFLAKE_ROLE="ACCOUNTADMIN"
export SNOWFLAKE_AUTHENTICATOR="SNOWFLAKE_JWT"
```

---

## Part C — Snowflake key-pair (JWT)

### C1. Generate keys locally (no passphrase for simplicity in dev)

```bash
mkdir -p ~/.snowflake/finnhub-dev
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out ~/.snowflake/finnhub-dev/rsa_key.p8 -nocrypt
openssl rsa -in ~/.snowflake/finnhub-dev/rsa_key.p8 -pubout -out ~/.snowflake/finnhub-dev/rsa_key.pub
```

Keep `rsa_key.p8` private; never commit it or paste it in chat.

### C2. Register the public key in Snowflake

Strip PEM headers and newlines from the public key, or use Snowflake’s one-line format.

**Option — SQL with file read (SnowSQL / local client):** many teams paste the single-line key:

```sql
ALTER USER TERRAFORM_SVC SET RSA_PUBLIC_KEY='MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A...';
```

To build the one-liner on macOS:

```bash
grep -v 'BEGIN\|END' ~/.snowflake/finnhub-dev/rsa_key.pub | tr -d '\n' | pbcopy
```

Then paste into the `RSA_PUBLIC_KEY='...'` statement in a Worksheet and run it.

### C3. Point Terraform at the private key

The provider reads the **PEM contents** from the environment:

```bash
export SNOWFLAKE_PRIVATE_KEY="$(cat ~/.snowflake/finnhub-dev/rsa_key.p8)"
```

If you used a passphrase on the key (optional), also set `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`.

---

## Part D — Run Step 1 validation

Install [Terraform](https://developer.hashicorp.com/terraform/install) 1.5+ if needed:

```bash
terraform -version
```

From the repo:

```bash
cd infra/terraform/envs/dev
terraform init
terraform plan
```

**Success looks like:**

- Plan completes with **no resources to add** (only data reads).
- Outputs will show `aws_account_id` and `snowflake_builtin_database = "SNOWFLAKE"`.

Optional:

```bash
terraform apply   # still only refreshes data sources / outputs; safe for Step 1
```

---

## Environment variable cheat sheet

| Variable | Required | Purpose |
|----------|----------|---------|
| `AWS_ACCESS_KEY_ID` | Yes | IAM user access key |
| `AWS_SECRET_ACCESS_KEY` | Yes | IAM user secret |
| `AWS_REGION` / `AWS_DEFAULT_REGION` | Yes | e.g. `us-east-1` |
| `SNOWFLAKE_ORGANIZATION_NAME` | Yes | From Admin → Accounts |
| `SNOWFLAKE_ACCOUNT_NAME` | Yes | From Admin → Accounts |
| `SNOWFLAKE_USER` | Yes | e.g. `TERRAFORM_SVC` |
| `SNOWFLAKE_ROLE` | Yes | e.g. `ACCOUNTADMIN` (dev) |
| `SNOWFLAKE_AUTHENTICATOR` | Yes | `SNOWFLAKE_JWT` |
| `SNOWFLAKE_PRIVATE_KEY` | Yes | PEM body of `rsa_key.p8` |

Optional: copy `terraform.tfvars.example` → `terraform.tfvars` for `aws_region` / `snowflake_role` only.

---

## Step B — Apply S3 + IAM (`modules/aws_s3_iam`)

The dev stack now calls this module. **First apply** creates real AWS resources (small ongoing cost if you upload data; lifecycle keeps staging near zero).

1. Ensure AWS + Snowflake env vars are still set (Step 1).
2. Review the plan:

   ```bash
   cd infra/terraform/envs/dev
   terraform plan
   ```

   Expect roughly: 1 S3 bucket (+ encryption, lifecycle, public access block), 1 IAM role, 1 inline policy. Snowflake data source is read-only.

3. Apply when ready:

   ```bash
   terraform apply
   ```

4. Save outputs (needed for Step C):

   ```bash
   terraform output snowflake_storage_role_arn
   terraform output staging_s3_url
   ```

   `snowflake_s3_trust_configured = false` is normal until Step C + a second AWS apply.

Module details: [modules/aws_s3_iam/README.md](modules/aws_s3_iam/README.md).

## Next steps (after Step B)

1. **Step C** — `modules/snowflake_env/` + storage integration using the outputs above.
2. **Step B (again)** — set `snowflake_storage_aws_*` in `terraform.tfvars` from `DESC STORAGE INTEGRATION`, then `apply` to finalize IAM trust.

Do not proceed to `apply` until `plan` looks correct.

---

## Troubleshooting

### `private_key` conflicts with `password`

You are using JWT (`SNOWFLAKE_PRIVATE_KEY`) but a password is also loaded (often `SNOWFLAKE_PASSWORD` or `password` in `~/.snowflake/config`). Run `unset SNOWFLAKE_PASSWORD SNOWFLAKE_PROFILE` and use JWT env vars only.

### AWS (new) signup — stay on Free Tier **without** activating advanced features

**Activating advanced features is not a monthly subscription**, but it **removes project spend limits**, which makes accidental charges easier. Staying on **Sign up for AWS (new)** + Free Tier is reasonable for learning.

On this path, AWS **manages SCPs** (you cannot edit them until advanced activation). Two practical rules:

1. **Use your project’s home Region** — not necessarily `us-east-1`.  
   [settings.aws.com](https://settings.aws.com) → **Projects** → your project → **Additional info** → **Region** (e.g. `us-east-2`, `eu-west-1`, `ap-southeast-2`).  
   Set **the same Region everywhere**:

   ```bash
   export AWS_REGION="<your-project-home-region>"
   export AWS_DEFAULT_REGION="$AWS_REGION"
   ```

   In `envs/dev/terraform.tfvars` (copy from example): `aws_region = "<your-project-home-region>"`.

   Many `explicit deny in a service control policy` errors on S3/Lambda/EC2 are **Region mismatch**, not missing IAM. See [AWS Builder: fixing SCP deny](https://builder.aws.com/content/3KXqVfIYB2dJkiTDARJRMtPn8na/fixing-explicit-deny-in-a-service-control-policy-on-aws).

2. **Quick test before Terraform:**

   ```bash
   aws s3api create-bucket --bucket "finnhub-region-test-$(date +%s)" --region "$AWS_REGION"
   ```

   (Add `--create-bucket-configuration LocationConstraint=$AWS_REGION` if `AWS_REGION` is not `us-east-1`.) Delete the test bucket in the console when done.

**Learning cost:** an empty private S3 bucket + 14-day lifecycle is typically **pennies or free** within Free Tier; keep spend limits enabled in AWS Settings.

**If you later want classic Terraform/IAM without project SCPs:** a separate **[Sign up for AWS (advanced)](https://docs.aws.amazon.com/accounts/latest/reference/sign-up-for-aws.html)** account (new email) gives traditional free tier + full regions — still set billing alerts; no need to “upgrade” your current AWS (new) account.

### `AccessDenied` on `s3:CreateBucket` with **explicit deny in a service control policy**

Your IAM user is in an **AWS Organization** whose **SCP** blocks creating S3 buckets (even if the user has `AdministratorAccess`). The error names something like `service_control_policy/p-...`.

**This cannot be fixed in Terraform.** Someone with **AWS Organizations admin** access (often a different payer/management account) must either:

- Allow `s3:CreateBucket` for your account or OU, or  
- Provision an approved staging bucket and give your IAM user access to that bucket only.

For a **personal learning project**, a **standalone AWS account** (not linked to a restrictive org) is usually the fastest path. AWS Academy, employer, or sandbox orgs often lock down S3.

To confirm the org:

```bash
aws organizations describe-account --account-id "$(aws sts get-caller-identity --query Account --output text)" 2>/dev/null || echo "No org API access (not an admin)"
```

### `InvalidClientTokenId` / invalid security token (AWS)

Terraform’s AWS provider could not call STS with your current credentials.

1. Re-export keys from the IAM user you created (no quotes typos, no trailing spaces):

   ```bash
   export AWS_ACCESS_KEY_ID="AKIA..."
   export AWS_SECRET_ACCESS_KEY="..."
   export AWS_REGION="us-east-1"
   ```

2. If you use **long-term IAM user keys**, clear any stale session token (leftover from SSO or assumed-role):

   ```bash
   unset AWS_SESSION_TOKEN
   ```

3. Verify outside Terraform:

   ```bash
   aws sts get-caller-identity
   ```

   This must succeed before `terraform plan` will.

### `snowflake_database_datasource` preview feature

Enabled in `envs/dev/providers.tf` via `preview_features_enabled`. If another Snowflake data source errors similarly, add its feature name from the error message to that list.
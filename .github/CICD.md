# CI/CD

This document describes the GitHub Actions pipeline for `finnhub-kafka-medallion-platform`. It is written so a future reader can understand what runs, why it runs, what Snowflake sees during a pull request, and how to operate the system locally.

The short version:

1. All development happens on a child branch.
2. A pull request into `main` runs CI.
3. CI checks Python, Terraform, Flyway layout, SQLFluff, and Snowflake SQL.
4. Snowflake SQL is compiled in a temporary PR schema. Live warehouse objects stay unchanged.
5. After merge, Flyway migrates the live warehouse.
6. After the PR is closed, the temporary PR schema is dropped.

## Ownership split

CI/CD sits on top of a deliberate split of responsibilities:

| Owner | What it owns | What it does not own |
|---|---|---|
| Terraform | Snowflake infrastructure: database, schemas, warehouse, roles, grants | Tables, views, stages, file formats |
| Flyway | Snowflake objects in `BRONZE`, `SILVER`, `GOLD`, `SEMANTIC` | Data movement |
| Airflow | Data flow: Postgres → MinIO → Snowflake staging, then gold refresh | Object definitions |
| GitHub Actions | Validation on PRs, Flyway migrate on `main`, CI schema cleanup | Local Docker stack, Terraform apply |

Live warehouse names today:

| Layer | Object |
|---|---|
| Bronze | `FINNHUB_DW.BRONZE.FINNHUB_PARQUET` |
| Bronze | `FINNHUB_DW.BRONZE.MINIO_LANDING` |
| Bronze | `FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES` |
| Silver | `FINNHUB_DW.SILVER.INT_FINNHUB_TRADES` |
| Gold | `FINNHUB_DW.GOLD.FCT_TRADES_DAILY` |
| Semantic | `FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY` |
| Semantic | `FINNHUB_DW.SEMANTIC.SEM_TRADES_SYMBOL_SUMMARY` |

Flyway SQL lives under [`flyway/sql/`](../flyway/sql/):

```text
flyway/sql/
  01_bronze/     V files: file format, stage, staging table
  02_silver/     R__02_*.sql
  03_gold/       R__03_*.sql
  04_semantic/   R__04_*.sql
```

Bronze stays versioned (`V`) because tables, stages, and file formats keep state. Silver, gold, and semantic are repeatable (`R`) `CREATE OR REPLACE` definitions. See [`flyway/README.md`](../flyway/README.md).

## Branching and `main` protection

Direct pushes to `main` are blocked. Force pushes and branch deletion are also blocked. Protection is enforced for admins.

Required status checks on `main` today:

- `Python tests and lint`
- `Terraform validate`
- `Flyway layout`

These checks also run on every PR, and they currently are **not** required to merge:

- `SQLFluff lint`
- `Snowflake compile`

A pull request is required. Approving reviews are not required (`required_approving_review_count = 0`). The required checks must be up to date with `main` before merge (`strict = true`).

Normal flow:

```bash
git checkout main
git pull origin main
git checkout -b feature/my-change
# edit, commit
git push -u origin HEAD
gh pr create
```

If `git push` fails because the branch tracks `origin/main`, push with `-u origin HEAD` so the child branch is created on the remote.

## Workflow map

| Workflow | File | Trigger | Purpose |
|---|---|---|---|
| CI | [`.github/workflows/ci.yml`](workflows/ci.yml) | every pull request, and pushes to `main` | Validate the change |
| CD Flyway | [`.github/workflows/cd-flyway.yml`](workflows/cd-flyway.yml) | push to `main` that changes `flyway/**` or the CD workflow itself; also `workflow_dispatch` | Migrate live Snowflake objects |
| CD Drop CI schema | [`.github/workflows/cd-drop-ci-schema.yml`](workflows/cd-drop-ci-schema.yml) | pull request `closed` | Drop `FINNHUB_DW.CI_<pr_name>` |

```text
child branch
    │
    ▼
pull request ──► CI
                  ├─ Python tests and lint
                  ├─ Terraform validate
                  ├─ Flyway layout
                  ├─ SQLFluff lint
                  └─ Snowflake compile ──► FINNHUB_DW.CI_<pr_name>
                                            (kept until the PR closes)
    │
    ▼
merge to main
    ├─ CD Flyway ──► flyway migrate on live BRONZE/SILVER/GOLD/SEMANTIC
    └─ CD Drop CI schema ──► DROP SCHEMA CI_<pr_name>
```

CI concurrency is `ci-<workflow>-<ref>` with `cancel-in-progress: true`. A newer push to the same PR cancels the previous CI run.

Flyway CD concurrency is `flyway-snowflake-dev` with `cancel-in-progress: false`, so two migrates do not overlap or cancel each other.

Drop-schema concurrency is per PR number.

## Secrets and identity

Snowflake jobs authenticate with JWT. The private key is stored as a GitHub Actions secret and written to a temp file on the runner. The key is never committed.

| Secret | Meaning |
|---|---|
| `SNOWFLAKE_ORGANIZATION_NAME` | Snowflake organization name from `CURRENT_ORGANIZATION_NAME()` |
| `SNOWFLAKE_ACCOUNT_NAME` | Snowflake account name from `CURRENT_ACCOUNT_NAME()` |
| `SNOWFLAKE_DATABASE` | `FINNHUB_DW` |
| `SNOWFLAKE_WAREHOUSE` | `FINNHUB_XSMALL_WH` |
| `SNOWFLAKE_FLYWAY_USER` | Service user, currently `TERRAFORM_SVC` |
| `SNOWFLAKE_FLYWAY_ROLE` | Role used by Flyway and CI, currently `FINNHUB_FLYWAY_ROLE` |
| `SNOWFLAKE_PRIVATE_KEY` | PEM contents of the RSA private key |

The Snowflake account identifier used by the Python connector is `{organization}-{account}`.

Laptop equivalents live in the environment, not in git:

```bash
export SNOWFLAKE_ORGANIZATION_NAME="YOUR_ORG"
export SNOWFLAKE_ACCOUNT_NAME="YOUR_ACCOUNT"
export SNOWFLAKE_DATABASE="FINNHUB_DW"
export SNOWFLAKE_WAREHOUSE="FINNHUB_XSMALL_WH"
export SNOWFLAKE_FLYWAY_USER="TERRAFORM_SVC"
export SNOWFLAKE_FLYWAY_ROLE="FINNHUB_FLYWAY_ROLE"
export SNOWFLAKE_PRIVATE_KEY_FILE="$HOME/.snowflake/finnhub-dev/rsa_key.p8"
```

Terraform creates `FINNHUB_FLYWAY_ROLE` and grants it warehouse, schema, and CI-schema privileges. `ACCOUNTADMIN` stays on Terraform apply only.

CI compile grants inspect access on the PR schema to `FINNHUB_RW_ROLE`. Query the CI objects with a role that can use that schema.

## CI jobs

### Python tests and lint

Runner: Ubuntu, Python 3.12.

Installs the package with cloud extras, plus `pytest` and `ruff`.

```bash
ruff check src airflow/dags tests .github/scripts
pytest tests/test_trade_kafka_contract.py \
       tests/test_pg_to_minio_layout.py \
       tests/test_snowflake_load.py \
       tests/test_compile_flyway_sql.py -v
```

These tests do not need Kafka, Postgres, MinIO, or Snowflake. They cover payload contracts, MinIO path helpers, Snowflake load SQL helpers, and the CI compile planner.

### Terraform validate

Terraform version: `1.9.8`.

Runs from `infra/terraform/envs/dev`:

1. `terraform fmt -check -recursive` from `infra/terraform`
2. `terraform init -backend=false -input=false`
3. `terraform validate`

CI does **not** run `terraform plan` or `terraform apply`. Infrastructure changes are still applied from a laptop. The validate job only proves the configuration is syntactically valid.

`SNOWFLAKE_AUTHENTICATOR=SNOWFLAKE_JWT` is set so the provider can initialize without a password.

### Flyway layout

[`check_flyway_layout.py`](scripts/check_flyway_layout.py) enforces the folder contract:

| Folder | Allowed files |
|---|---|
| `01_bronze` | `V<version>__<name>.sql` |
| `02_silver` | `R__02_<name>.sql` |
| `03_gold` | `R__03_<name>.sql` |
| `04_semantic` | `R__04_<name>.sql` |

Downstream folders may not contain `V` files. Unexpected folders under `flyway/sql/` fail the check. This keeps Flyway execution order aligned with the medallion layers: bronze, then silver, then gold, then semantic.

### SQLFluff lint

SQLFluff is configured in [`pyproject.toml`](../pyproject.toml):

- dialect: `snowflake`
- templater: `raw`
- indent: 2 spaces
- max line length: 100
- `RF04` excluded, because names such as `VOLUME` are valid identifiers here

CI runs:

```bash
sqlfluff lint flyway/sql
```

Format locally before opening a PR:

```bash
sqlfluff fix flyway/sql
sqlfluff lint flyway/sql
```

If an already-applied bronze `V` file is reformatted, Flyway checksums change. After that change is on `main`, run `flyway -environment=dev repair` once from `flyway/`, then `migrate` / `validate`. Repeatable `R` files do not need repair; Flyway reruns them when the checksum changes.

### Snowflake compile

This job runs only on pull requests. It does **not** run `flyway migrate` against live objects.

The job:

1. Checks out the full git history (`fetch-depth: 0`) so it can diff against the PR base branch.
2. Writes the Snowflake private key to the runner temp directory.
3. Runs [`compile_flyway_sql.py`](scripts/compile_flyway_sql.py).

If the PR does not change any file under `flyway/sql/`, the script prints `No Flyway SQL changes detected; skipping Snowflake compile` and exits successfully. That is why a CI-only or docs-only PR does not create a Snowflake schema.

## Snowflake compile design

The compile job is the warehouse equivalent of a dbt CI schema, with two extra rules:

- keep the schema until the PR closes, so a human can query it
- build only the changed objects and their downstream dependents

### Schema name

The schema name is `CI_<pr_name>`.

`<pr_name>` is the PR **branch** name, not the PR title and not the PR number. The name is uppercased, and every run of non-alphanumeric characters becomes `_`.

| Branch | CI schema |
|---|---|
| `ggozali_test_create_symbol_summary_semantic` | `FINNHUB_DW.CI_GGOZALI_TEST_CREATE_SYMBOL_SUMMARY_SEMANTIC` |
| `ci/keep-schema-until-merge` | `FINNHUB_DW.CI_CI_KEEP_SCHEMA_UNTIL_MERGE` |
| `ci/dependency-aware-compile` | `FINNHUB_DW.CI_CI_DEPENDENCY_AWARE_COMPILE` |

The schema is transient. On each successful compile of the same PR, CI drops and recreates that schema so the objects match the latest commit.

Local override: `SNOWFLAKE_CI_SCHEMA=CI_LOCAL_MANUAL`.

### Change detection

The planner diffs Flyway SQL against the PR base branch:

```bash
git diff --name-only origin/main...HEAD -- flyway/sql
```

On GitHub, `GITHUB_BASE_REF` is the PR base, usually `main`. Locally the default base is also `main`.

Overrides:

| Variable | Effect |
|---|---|
| `SNOWFLAKE_CI_CHANGED_FILES` | Comma-separated paths treated as changed, ignoring git |
| `SNOWFLAKE_CI_FULL=1` | Treat every Flyway SQL file as changed |

If git cannot compute the diff, CI falls back to building every object.

### Dependency graph

Each Flyway file must create exactly one object. The planner reads:

- the created object name and live schema from the `CREATE` statement
- referenced objects from fully qualified names matching `FINNHUB_DW.<BRONZE|SILVER|GOLD|SEMANTIC>.<OBJECT>`

Current graph:

```text
FINNHUB_PARQUET
    └── MINIO_LANDING

STG_FINNHUB_TRADES
    └── INT_FINNHUB_TRADES
            └── FCT_TRADES_DAILY
                    └── SEM_TRADES_DAILY
                            └── SEM_TRADES_SYMBOL_SUMMARY
```

`MINIO_LANDING` depends on `FINNHUB_PARQUET` because the stage SQL sets `FILE_FORMAT = FINNHUB_DW.BRONZE.FINNHUB_PARQUET`. The staging table does not reference the stage in SQL, so a file-format change rebuilds the file format and the stage, and leaves the staging table alone.

Selected objects = changed objects + every downstream dependent.

| Change | Objects built in the CI schema |
|---|---|
| New or edited `SEM_TRADES_SYMBOL_SUMMARY` | `SEM_TRADES_SYMBOL_SUMMARY` |
| Edit `FCT_TRADES_DAILY` | `FCT_TRADES_DAILY`, `SEM_TRADES_DAILY`, `SEM_TRADES_SYMBOL_SUMMARY` |
| Edit `INT_FINNHUB_TRADES` | silver + gold + both semantic views |
| Edit `STG_FINNHUB_TRADES` | staging + silver + gold + both semantic views |
| Edit `FINNHUB_PARQUET` | `FINNHUB_PARQUET`, `MINIO_LANDING` |
| No `flyway/sql` change | nothing; compile is skipped |

If the warehouse later has three bronze tables and a new semantic view depends on only one of them, CI builds that one path. The unused bronze tables are left alone.

### Rewrite and defer

Flyway SQL always uses live names such as `FINNHUB_DW.GOLD.FCT_TRADES_DAILY`. CI rewrites those names per object:

- if the referenced object is in the selected set, rewrite it to `FINNHUB_DW.CI_<pr_name>.<OBJECT>`
- if the referenced object is unchanged, leave the live name in place

That second rule is defer. A new semantic view reads production upstream data. A gold change rebuilds gold in CI, and that CI gold table reads live silver.

Example: PR changes only `R__04_semantic_sem_trades_symbol_summary.sql`.

```sql
-- original
CREATE OR REPLACE VIEW FINNHUB_DW.SEMANTIC.SEM_TRADES_SYMBOL_SUMMARY AS
SELECT ... FROM FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY;

-- compiled in CI
CREATE OR REPLACE VIEW FINNHUB_DW.CI_<pr_name>.SEM_TRADES_SYMBOL_SUMMARY AS
SELECT ... FROM FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY;
```

Example: PR changes `R__03_gold_fct_trades_daily.sql`.

```sql
-- CI gold reads live silver
CREATE OR REPLACE DYNAMIC TABLE FINNHUB_DW.CI_<pr_name>.FCT_TRADES_DAILY
...
FROM FINNHUB_DW.SILVER.INT_FINNHUB_TRADES

-- CI semantic reads CI gold
CREATE OR REPLACE VIEW FINNHUB_DW.CI_<pr_name>.SEM_TRADES_DAILY
...
FROM FINNHUB_DW.CI_<pr_name>.FCT_TRADES_DAILY
```

Defer is cheaper than cloning the whole medallion stack. The tradeoff is isolation: a CI object that reads live upstream data can change if Airflow loads new trades while the PR is open.

### Hydration, refresh, grants

After the selected SQL runs:

1. **Hydrate tables.** If a selected object is a table and the live table exists, CI copies shared columns from live into the CI table. A brand-new bronze table with no live counterpart stays empty.
2. **Refresh dynamic tables.** Each selected dynamic table is refreshed once, then suspended. Suspend keeps the snapshot queryable and stops the CI table from using warehouse credits on `TARGET_LAG`.
3. **Verify.** CI checks that every selected object exists, and runs `COUNT(*)` on tables, views, and dynamic tables.
4. **Grant.** `FINNHUB_RW_ROLE` receives `USAGE` on the CI schema and `SELECT` on tables, views, and dynamic tables in that schema.
5. **Protect live objects.** CI queries the live bronze, silver, gold, and daily semantic objects to confirm they are still readable.

If any step fails, CI drops the incomplete CI schema. A failed compile does not leave a half-built schema behind.

If the compile succeeds, the schema stays in Snowflake until the PR is closed.

### What CI never does

- It does not run `flyway migrate` on a pull request.
- It does not write to live `BRONZE`, `SILVER`, `GOLD`, or `SEMANTIC` objects.
- It does not load MinIO files or run Airflow DAGs.
- It does not apply Terraform.

## Inspecting a PR in Snowflake

After `Snowflake compile` succeeds, open Snowsight and query the CI schema. The GitHub Actions job summary also prints the schema name and the objects that were built.

Find current CI schemas:

```sql
SHOW SCHEMAS LIKE 'CI_%' IN DATABASE FINNHUB_DW;
SHOW VIEWS IN SCHEMA FINNHUB_DW.CI_<pr_name>;
SHOW DYNAMIC TABLES IN SCHEMA FINNHUB_DW.CI_<pr_name>;
SHOW TABLES IN SCHEMA FINNHUB_DW.CI_<pr_name>;
```

Inspect a new semantic view:

```sql
SELECT *
FROM FINNHUB_DW.CI_<pr_name>.SEM_TRADES_SYMBOL_SUMMARY
ORDER BY SYMBOL;
```

Compare a gold change with production. Compare metric columns. `UPDATED_AT` is a refresh timestamp and can differ even when the metrics match.

```sql
SELECT TRADE_DATE, SYMBOL, TRADE_COUNT, TOTAL_VOLUME, VWAP,
       OPEN_PRICE, HIGH_PRICE, LOW_PRICE, CLOSE_PRICE
FROM FINNHUB_DW.GOLD.FCT_TRADES_DAILY
MINUS
SELECT TRADE_DATE, SYMBOL, TRADE_COUNT, TOTAL_VOLUME, VWAP,
       OPEN_PRICE, HIGH_PRICE, LOW_PRICE, CLOSE_PRICE
FROM FINNHUB_DW.CI_<pr_name>.FCT_TRADES_DAILY;
```

Compare object definitions:

```sql
SELECT GET_DDL('DYNAMIC_TABLE', 'FINNHUB_DW.GOLD.FCT_TRADES_DAILY');
SELECT GET_DDL('DYNAMIC_TABLE', 'FINNHUB_DW.CI_<pr_name>.FCT_TRADES_DAILY');
```

Use the CI schema while the PR is open. After merge or close, the drop workflow removes it.

## CD Flyway

[`cd-flyway.yml`](workflows/cd-flyway.yml) runs when `main` receives a commit that changes `flyway/**` or the CD workflow file. It can also be started manually with `workflow_dispatch`.

The job:

1. Installs Flyway `13.15.0`
2. Writes the Snowflake private key
3. Runs, from the `flyway/` directory:
   - `flyway -environment=dev info`
   - `flyway -environment=dev migrate`
   - `flyway -environment=dev validate`

Flyway must run from `flyway/` with `-environment=dev`. The JDBC URL is built from environment variables in [`flyway/flyway.toml`](../flyway/flyway.toml). History lives in `FINNHUB_DW.BRONZE.FLYWAY_SCHEMA_HISTORY`. `clean` is disabled.

This is the only automated path that changes live warehouse objects. Laptop migrate remains available for debugging:

```bash
cd flyway
flyway -environment=dev info
flyway -environment=dev migrate
flyway -environment=dev validate
```

A merge that changes only Python, Terraform, or docs does not start Flyway CD.

## CD Drop CI schema

[`cd-drop-ci-schema.yml`](workflows/cd-drop-ci-schema.yml) runs when a pull request is closed, whether it was merged or abandoned.

It computes the same `CI_<pr_name>` from the PR branch and runs:

```sql
DROP SCHEMA IF EXISTS FINNHUB_DW.CI_<pr_name> CASCADE;
```

[`drop_ci_schema.py`](scripts/drop_ci_schema.py) refuses to drop any schema whose name does not match `CI_[A-Z0-9_]+`. That guard keeps the cleanup job from targeting live medallion schemas.

If a PR never compiled Snowflake SQL, the drop is a no-op because `IF EXISTS` is used.

## Local reproduction

Install the project and tools:

```bash
pip install -e ".[dev]"
```

Run the same checks CI runs, except Snowflake compile:

```bash
ruff check src airflow/dags tests .github/scripts
pytest tests/test_trade_kafka_contract.py \
       tests/test_pg_to_minio_layout.py \
       tests/test_snowflake_load.py \
       tests/test_compile_flyway_sql.py -v
python .github/scripts/check_flyway_layout.py
sqlfluff lint flyway/sql
terraform -chdir=infra/terraform fmt -check -recursive
```

Run the Snowflake compile locally after exporting the Flyway variables:

```bash
# Use the current branch diff against main
python .github/scripts/compile_flyway_sql.py

# Rebuild every object
SNOWFLAKE_CI_FULL=1 python .github/scripts/compile_flyway_sql.py

# Pretend only one file changed
SNOWFLAKE_CI_CHANGED_FILES="flyway/sql/04_semantic/R__04_semantic_sem_trades_symbol_summary.sql" \
  python .github/scripts/compile_flyway_sql.py
```

A local compile keeps the schema, just like CI. Drop it yourself when finished:

```sql
DROP SCHEMA IF EXISTS FINNHUB_DW.CI_LOCAL CASCADE;
```

or set `GITHUB_PR_NAME` / `SNOWFLAKE_CI_SCHEMA` to the schema you created, then run `python .github/scripts/drop_ci_schema.py` from `.github/scripts`.

## End-to-end example: add a semantic view

1. Create a branch and add `flyway/sql/04_semantic/R__04_semantic_<name>.sql`.
2. Keep the file name on the `R__04_` pattern, fully qualify objects, and point the view at the correct upstream object.
3. Run `sqlfluff fix flyway/sql` and the local tests.
4. Open a PR.
5. CI layout and SQLFluff check the file. Snowflake compile creates `FINNHUB_DW.CI_<branch>` with only that view, reading live upstream data.
6. Query the CI view in Snowflake and compare it with the intended business definition.
7. Merge the PR.
8. Flyway CD runs `migrate` on `main` and creates the live semantic view.
9. The drop workflow removes the CI schema.

## End-to-end example: change the gold dynamic table

1. Edit `flyway/sql/03_gold/R__03_gold_fct_trades_daily.sql` in place. Gold is repeatable, so the change is a `CREATE OR REPLACE`.
2. Open a PR.
3. CI builds CI gold plus both semantic views. CI gold reads live silver. CI semantic views read CI gold.
4. In Snowflake, compare live gold with CI gold on the metric columns.
5. Merge. Flyway CD replaces the live gold definition and reruns the semantic `R` files if their checksums changed.
6. The CI schema is dropped.

## Failure guide

| Symptom | Likely cause | What to do |
|---|---|---|
| `Python tests and lint` fails | ruff or pytest | Run the same commands locally |
| `Flyway layout` fails | file name or folder does not match `V` / `R__02` / `R__03` / `R__04` | Rename the file |
| `SQLFluff lint` fails | formatting | `sqlfluff fix flyway/sql` |
| `Snowflake compile` fails on connect | missing secret or bad private key | Check the seven GitHub secrets |
| `Snowflake compile` fails on SQL | invalid Snowflake SQL, missing upstream object, or bad rewrite | Read the job log; the failing file name is printed |
| Compile skipped unexpectedly | git diff found no `flyway/sql` change | Confirm the SQL file is committed and the PR base is `main` |
| CI schema missing after a green compile | PR did not change Flyway SQL, or compile was skipped | Check the Snowflake compile log |
| Cannot query the CI schema | role lacks grants | Use `FINNHUB_RW_ROLE` after the grant step, or `FINNHUB_FLYWAY_ROLE` |
| Flyway CD checksum mismatch | an applied bronze `V` file was edited | Restore the applied text, or `flyway repair` after the new text is on `main` |
| `flyway` cannot resolve env vars | laptop shell is missing exports | Export the Snowflake variables before `info` / `migrate` |
| PR create says no commits between `main` and the branch | branch was pushed at `main`'s SHA | Commit on the child branch, then `git push -u origin HEAD` |

## File index

| Path | Role |
|---|---|
| [`.github/workflows/ci.yml`](workflows/ci.yml) | PR and `main` validation |
| [`.github/workflows/cd-flyway.yml`](workflows/cd-flyway.yml) | Live Flyway migrate |
| [`.github/workflows/cd-drop-ci-schema.yml`](workflows/cd-drop-ci-schema.yml) | Drop CI schema on PR close |
| [`.github/scripts/check_flyway_layout.py`](scripts/check_flyway_layout.py) | Folder and file-name contract |
| [`.github/scripts/compile_flyway_sql.py`](scripts/compile_flyway_sql.py) | Dependency-aware Snowflake compile |
| [`.github/scripts/drop_ci_schema.py`](scripts/drop_ci_schema.py) | Safe CI schema drop |
| [`tests/test_compile_flyway_sql.py`](../tests/test_compile_flyway_sql.py) | Planner, naming, and rewrite tests |
| [`flyway/flyway.toml`](../flyway/flyway.toml) | Flyway Snowflake connection |
| [`pyproject.toml`](../pyproject.toml) | Ruff, pytest, SQLFluff config |

## Current limits

These are intentional limits of the current pipeline, not hidden behavior:

- Terraform is validated, not applied, by GitHub Actions.
- Airflow DAGs and the Docker stack are not deployed by GitHub Actions.
- SQLFluff and Snowflake compile run on PRs, and they are not yet required merge checks.
- Dependency parsing understands fully qualified `FINNHUB_DW.<schema>.<object>` names. Unqualified names are invisible to the planner.
- Each Flyway SQL file must create exactly one object.
- Defer reads live upstream data, so CI results can move if production data changes while the PR is open.
- CI copies data only for selected tables. A deferred view or dynamic table reads live upstream objects directly.

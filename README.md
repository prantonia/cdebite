# CDEBite Data Platform

Capstone project, Core Data Engineers Cohort 3.

CDEBite is a food delivery company in Lisbon, Porto, Braga and Coimbra. Its data sits in three places that don't talk to each other:

- a Supabase Postgres database (users, restaurants, couriers, orders, order items, payments)
- an S3 bucket of Parquet files (app clickstream events and courier GPS pings)
- four Google Sheets kept by the operations team (courier shifts, restaurant contracts, refunds, promos)

This repository builds one platform for all of it. Every source lands in a GCS data lake as Parquet, is loaded into BigQuery, and is modelled with dbt to answer four business questions:

1. **Order profitability:** which orders, restaurants and cities make or lose money?
2. **Delivery performance:** where and when are orders late?
3. **Promo performance:** which promo codes are used outside their rules, and what does that cost?
4. **Data reconciliation:** where do the sources disagree with each other?

![Architecture](docs/images/architecture.png)

---

## Contents

- [How it works](#how-it-works)
- [Repository layout](#repository-layout)
- [Tools and why](#tools-and-why)
- [Pipeline design](#pipeline-design)
- [Data model](#data-model)
- [Setup](#setup)
- [Running locally](#running-locally)
- [Running on the VM](#running-on-the-vm)
- [CI/CD](#cicd)
- [Security and governance](#security-and-governance)
- [Cost](#cost)
- [Assumptions](#assumptions)
- [Findings](#findings)

---

## How it works

1. **Check.** Every day, Airflow first asks each source whether anything is new or changed since the last run. This check is cheap: a row count and a `MAX(updated_at)` in Postgres, a file listing with ETags in S3, and the last-modified time of each Google Sheet.
2. **Extract.** Only the changed tables, files and sheets (plus anything extracted earlier whose load failed) are copied to the lake (`gs://<project>-lake/raw/...`) as Snappy Parquet. Each row gets `_loaded_at`, `_batch_id` and `_source_file`, and each file is registered in `ops.lake_files`.
3. **Load.** Only lake files that are not loaded yet go into BigQuery `raw.*`, using free batch load jobs.
4. **Guard.** dbt checks source freshness on every run, before any build.
5. **Transform.** If anything new arrived, dbt builds staging → intermediate → marts and runs its 254 data tests and 3 unit tests.
6. **Report.** A Looker Studio dashboard and the management deck read from the marts.

Each phase keeps its own watermark in `ops.ingestion_watermarks` and writes an audit row to `ops.ingestion_audit`. A re-run of the same day therefore finds nothing to do and changes nothing.

**Where it runs.** Airflow and dbt run in Docker, from one image. During development the host is the developer's laptop (`docker-compose.local.yml`), using an impersonated `sa-pipeline` login. The production path is a private GCE VM with no public IP, defined in Terraform behind `create_airflow_vm` and switched off to avoid cost; it runs the same image from Docker Hub with its own service account. Everything else (lake, warehouse, secrets, IAM) lives in Google Cloud.

## Repository layout

```
.
├── .github/workflows/
│   ├── ci.yml                  # lint, tests, dbt parse, terraform validate, image build
│   └── cd.yml                  # build + push the image to Docker Hub (public)
├── airflow/dags/
│   └── cdebite_pipeline.py     # the daily DAG (branching, fan-out/fan-in, XCom)
├── extract/                    # one self-contained script per source
│   ├── extract_supabase.py     # Postgres → lake → raw   (6 tables)
│   ├── extract_s3.py           # S3 Parquet → lake → raw (2 entities, daily partitions)
│   └── extract_sheets.py       # Google Sheets → lake → raw (4 sheets)
├── dbt/
│   ├── models/staging/         # 12 views: clean, cast, dedupe (one per source table)
│   ├── models/intermediate/    # 10 models: business logic
│   ├── models/marts/core/      # star schema: facts + dimensions
│   ├── models/marts/business/  # 4 marts, one per business question
│   ├── snapshots/              # SCD2 history of users and restaurants
│   ├── seeds/peak_hours.csv    # lunch and dinner peak hours
│   ├── macros/                 # cleaning helpers, dev/prod schema names
│   ├── tests/                  # singular tests + unit tests
│   ├── data_dictionary/        # spec.py + generator: source and staging YAML and the data dictionary
│   └── docs/data_dictionary.md # every source and staging column (generated, do not edit by hand)
├── terraform/                  # all GCP infrastructure (state in GCS)
├── docker/Dockerfile           # Airflow 3.3.2 (slim) + extract scripts + dbt in one image
├── .dockerignore               # keeps caches, dbt output and .env files out of the image
├── docker-compose.yml          # base: Airflow services, used everywhere (the VM uses only this)
├── docker-compose.local.yml    # laptop override: build from source, mount code, use your gcloud login
├── scripts/deploy_vm.sh        # copy compose + .env to the VM over IAP and start it
├── tests/test_extract.py       # unit tests for the extract scripts
├── docs/images/architecture.png
├── .env.example                # every setting, with no secret values
├── requirements.txt / requirements-dev.txt / pyproject.toml
```

## Tools and why

| Need | Choice | Why |
|---|---|---|
| Cloud | **Google Cloud, europe-west3 (Frankfurt)** | Same region as the client's AWS data (eu-central-1), so data stays in the EU. BigQuery's free tier covers this data volume. |
| Data lake | **Google Cloud Storage** | Cheap and durable. Raw Parquet stays replayable if the warehouse needs rebuilding. Files move to Nearline after 30 days. |
| Warehouse | **BigQuery** | Serverless: nothing to size or keep running. Loading from GCS is free, and you pay only for what queries scan. |
| Extraction | **Python, one script per source** (pandas, pyarrow, boto3, SQLAlchemy, gspread) | 12 small sources do not justify Airbyte or Spark. Each script is plain and readable, and can be run on its own from the command line. |
| Transformation | **dbt Core + dbt-bigquery** | SQL with tests, docs, lineage, snapshots and incremental models. |
| Orchestration | **Apache Airflow 3.3.2**, LocalExecutor | Retries, backfills (catch-up from October), branching and dynamic task mapping. LocalExecutor fits on a laptop or one small VM. |
| Packaging | **Docker** (slim Airflow base), image on **Docker Hub** (public) | The same image runs on the laptop, the VM and a reviewer's machine. The slim base carries only the two Airflow providers used. A public Docker Hub repository is free and anyone can pull it, whereas public pulls from a cloud registry are charged as network egress. |
| Infrastructure | **Terraform**, remote state in a versioned GCS bucket | Everything is reproducible. The VM and NAT are behind a toggle, so they cost nothing until needed. |
| CI/CD | **GitHub Actions** | CI needs no credentials at all; CD only needs a Docker Hub access token, stored as a GitHub Secret. |
| Secrets | **GCP Secret Manager** + client **AWS SSM** | No secret in Git, in the image or in Terraform state. |

**Not used, on purpose:**

- **Airbyte** would need its own always-on VM. It would also add a second system to secure, and it can't do the per-source change checks described below.
- **Spark** is not needed: the biggest source is about 14 MB.

## Pipeline design

### The DAG

```
                  ┌─ supabase_check ─► supabase_extract[table…] ─► supabase_load[table…] ─┐
    (fan-out)     ├─ s3_check ─► s3_branch ─┬─► s3_extract[entity,day…] ─► s3_load[…] ────┤   (fan-in)
                  │                         └─► s3_no_new_data ───────────────────────────┤
                  └─ sheets_check ─► sheets_extract[sheet…] ─► sheets_load[sheet…] ───────┴─► dbt_source_freshness
                                                                                               │ (guard)
                                                                         anything_loaded ◄─────┘
                                                                              │ (short-circuit)
                                                                              └─► dbt_build
```

- **Fan-out.** Each `*_check` task returns what changed, plus anything extracted earlier but never loaded, and the extract and load tasks map over that list (`expand`). This gives one task per table, per S3 entity-day, or per sheet. An empty list skips the mapped tasks.
- **Branching.** `s3_branch` sends the run down `s3_no_new_data` when the partition is missing, empty or unchanged.
- **Freshness as a guard.** `dbt_source_freshness` runs after the loads on every run, before any build. If it errors, the marts are not rebuilt.
- **Fan-in.** `anything_loaded` collects the load summaries. It stops the run before dbt when nothing new reached the warehouse.
- **XCom** carries only small summaries (names, statuses, row counts). The data itself always moves through GCS.
- **Schedule.** The DAG runs `@daily` with `catchup=True` from 2 Oct 2026 and `max_active_runs=1`. Each run handles the previous day's S3 partition and re-checks a 2-day lookback for late or replaced files.
- **Reliability.** Tasks get 2 retries with a 2-minute delay and a 30-minute timeout; a whole run times out after 2 hours, so a hung connection can't block the backfill. A final failure posts to the Slack or Discord webhook stored in Secret Manager (`alert-webhook-url`).

### Incremental processing in both phases

| Source | Change check (before extracting) | Source → lake | Lake → warehouse |
|---|---|---|---|
| Supabase (6 tables) | `COUNT(*)` and `MAX(updated_at)` (or `created_at`) against the watermark. A falling count is flagged as a possible delete. | Rows newer than the extract watermark | Append the files not yet loaded; move the load watermark |
| S3 (2 entities) | File ETags against `ops.lake_files` | Copy new or changed files only | Replace that day: delete by `_source_date`, reload the day's files |
| Sheets (4) | Drive `modifiedTime` against the watermark | New snapshot only when the sheet changed | Load the newest snapshot (`WRITE_TRUNCATE`) |

**Control tables in BigQuery `ops`** (created by Terraform):

- `ingestion_watermarks`: one row per source, entity and stage (`extract` / `load`), holding the last watermark and source row count.
- `ingestion_audit`: one row per task run, with status, window, rows, files and message. Partitioned by day.
- `lake_files`: every file in the lake, with its source fingerprint, row count, and when and by which batch it was loaded. Empty S3 files are registered too (`row_count = 0`, marked loaded), so they are not reported as new on every run.

**No orphaned files.** If a load fails after its retries, its files stay in `lake_files` with `loaded_at = NULL`. Every check includes those entities (and S3 days, even outside the lookback window), so the next run loads them; the extract step finds nothing new and skips.

**Idempotency.**

- Lake paths are deterministic.
- S3 days are replaced, never appended twice.
- Watermarks only move forward and are written with `MERGE`.
- dbt staging keeps one row per primary key (`QUALIFY ROW_NUMBER() = 1`): the latest version by `updated_at`, then the latest load; for GPS pings and app events, the first arrival of a retried event.
- Facts are incremental: `merge` for orders; `insert_overwrite` by partition for events and pings, with a 3-day lookback.

### Running a script by hand

Every script works on its own, which helps with debugging and backfills:

```bash
python extract/extract_supabase.py --stage check
python extract/extract_supabase.py --stage all --tables orders payments
python extract/extract_s3.py --date 2026-10-15 --stage all
python extract/extract_sheets.py --stage extract
```

## Data model

- **Staging (12 views):** one per source table. They trim, cast, standardise UUIDs and codes, parse Sheets text into types (UTC), turn phone numbers into 10-digit national numbers (extension split off, `+1`/`001` prefix dropped), and deduplicate.
- **Intermediate (10 models):**
  - commission from the contract valid on the order date
  - courier cost: shift base pay pooled per city and day over that day's deliveries, plus the peak bonus
  - order timings and lateness
  - payment summary
  - refunds by order
  - promo rule compliance
  - promo cities: one row per promo code and city (`target_city = 'ALL'` expanded to every city)
  - shift-to-order matching
  - app sessions (30-minute inactivity rule)
  - GPS tracking per order
- **Marts:**
  - Core star schema:
    - `fct_orders` (incremental merge)
    - `fct_order_items`, `fct_payment_attempts`, `fct_refunds`, `fct_courier_shifts`, `fct_sessions`
    - `fct_app_events` and `fct_gps_pings` (insert_overwrite)
    - dimensions: `dim_date`, `dim_users`, `dim_restaurants`, `dim_restaurant_contracts`, `dim_couriers`, `dim_promos`
    - bridge: `dim_promo_cities` (promo code × city)
  - Business marts: `mart_order_profitability`, `mart_delivery_performance`, `mart_promo_performance`, `mart_data_reconciliation`.
- **Snapshots:** `snap_users` and `snap_restaurants` (SCD2).
- **Tests:** 254 data tests and 3 unit tests. They cover keys, relationships, accepted values, ranges, money arithmetic, phone length, one successful payment per order, no overlapping shifts, one row per promo and city, and refund ≤ order total.
- **Data dictionary:** every source and staging column, with type, description and PII flag, is in [`dbt/docs/data_dictionary.md`](dbt/docs/data_dictionary.md). The client provides only a schema listing (tables, columns, primary keys), so the descriptions come from profiling the data and from CDEBite's answers. The source and staging YAML files and this document are generated from `dbt/data_dictionary/spec.py`: edit the spec, then run `python dbt/data_dictionary/generate.py dbt`. CI fails if they drift apart. Intermediate and mart models are documented in their own YAML files and in `dbt docs`.

**Settings** (`dbt_project.yml` vars):

- lateness threshold: 60 minutes
- local time zone: Europe/Lisbon
- incremental lookback: 3 days
- peak hours: in `seeds/peak_hours.csv` (12:00, 13:00, 19:00, 20:00, 21:00)

## Setup

You need: a GCP project with billing (and a budget alert), the gcloud CLI, Terraform ≥ 1.6, Docker, Python 3.12, and access to the client's AWS account (read-only).

### 1. Bootstrap (one-time, by hand)

```bash
gcloud config set project cdebite-capstone-prantonia
gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com iam.googleapis.com
gcloud storage buckets create gs://cdebite-capstone-prantonia-tfstate \
  --location=europe-west3 --uniform-bucket-level-access
gcloud storage buckets update gs://cdebite-capstone-prantonia-tfstate --versioning
```

The state bucket is created by hand because Terraform needs it before it can store any state.

### 2. Infrastructure

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars   # fill in project_id, github_repository, developer_email
terraform init
terraform plan
terraform apply
terraform output
```

This creates:

- the lake bucket and the BigQuery datasets (`raw`, `ops`, `staging`, `intermediate`, `snapshots`, `marts`, plus `dev_*`)
- the three ops tables
- service accounts and IAM
- Secret Manager secrets (empty)
- an Artifact Registry repository and GitHub OIDC (Workload Identity Federation). These are kept for a keyless, private-registry setup, but the image is published to Docker Hub, so they stay unused and cost nothing while empty.
- the VPC

The VM and Cloud NAT come only with `create_airflow_vm = true`.

### 3. Secret values (by hand, never through Terraform)

```bash
printf '%s' 'AKIA...'        | gcloud secrets versions add aws-access-key-id --data-file=-
printf '%s' '...'            | gcloud secrets versions add aws-secret-access-key --data-file=-
printf '%s' 'https://...'    | gcloud secrets versions add alert-webhook-url --data-file=-
printf '%s' "$(openssl rand -base64 18)" | gcloud secrets versions add airflow-admin-password --data-file=-
```

The Supabase credentials are never copied. The extract script reads them from AWS SSM (`/production/supabase/database/credentials`) on every run.

### 4. Google Sheets

Make your own copies of the four sheets. Share each with `sa-pipeline@<project>.iam.gserviceaccount.com` as **Viewer**, and put their IDs in `.env`.

### 5. GitHub

1. On Docker Hub, create a **public** repository named `cdebite-pipeline`, and a personal access token with **Read & Write** access (Account settings → Personal access tokens).
2. In GitHub, under **Settings → Secrets and variables → Actions**, add:
   - **Variable** `DOCKERHUB_USERNAME`: your Docker Hub username
   - **Secret** `DOCKERHUB_TOKEN`: the access token. It's the only credential the workflows use. Store it only in GitHub, never in the repo, and revoke it on Docker Hub if it ever leaks.

## Running locally

This is how the project runs today: the laptop is the Airflow host.

```bash
git clone https://github.com/prantonia/cdebite.git && cd cdebite
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env                       # fill in; generate the Airflow secrets as shown inside

# Sign in as sa-pipeline (no key file). The exact command is printed by:
terraform -chdir=terraform output -raw local_impersonation_login

pytest -q                                  # unit tests
python extract/extract_supabase.py --stage check

# Airflow on your laptop (UI on http://localhost:8080)
docker compose -f docker-compose.yml -f docker-compose.local.yml up -d --build
```

Tip: `export COMPOSE_FILE=docker-compose.yml:docker-compose.local.yml` lets you drop the `-f` flags in that terminal (don't put it in `.env`: the VM uses that file too).

The local override builds the image from source and mounts `airflow/dags/`, `extract/` and `dbt/`, so edits show up without a rebuild. It also mounts your gcloud login read-only. Locally, `DBT_TARGET=dev` writes to the `dev_*` datasets, whose tables expire after 14 days.

To run dbt on its own:

```bash
set -a; source .env; set +a                # dbt reads GCP_PROJECT_ID and DBT_SERVICE_ACCOUNT from the environment
cd dbt
dbt deps
dbt build --target dev --profiles-dir .
dbt docs generate --profiles-dir . && dbt docs serve
```

## Running on the VM

The production path, currently switched off (`create_airflow_vm = false`, so the VM and Cloud NAT cost nothing). To turn it on:

```bash
# terraform.tfvars: create_airflow_vm = true
terraform -chdir=terraform apply
cp .env.example .env.vm        # leave the AWS keys empty: the VM reads them from Secret Manager
DOCKERHUB_USERNAME=prantonia ./scripts/deploy_vm.sh   # copies compose + .env over IAP, pulls the image, starts Airflow
gcloud compute ssh cdebite-airflow --zone europe-west3-a --tunnel-through-iap -- -L 8080:localhost:8080
```

Then open http://localhost:8080.

- The VM (e2-medium with 2 GB swap) has **no public IP**. It reaches the internet through Cloud NAT.
- SSH is allowed only from Google's IAP range. The Airflow UI is bound to `127.0.0.1`, so the tunnel is the only way in.
- To pick up a new image after CD, run `./scripts/deploy_vm.sh` again.
- To stop paying for the VM, set `create_airflow_vm = false` and apply.

## CI/CD

**`ci.yml`** runs on every pull request and every push to `main`:

- ruff lint and format check
- pytest (26 tests)
- `dbt parse`, plus a data-dictionary drift check
- `terraform fmt -check` and `terraform validate`
- a Docker build test

**`cd.yml`** runs on every push to `main`. It signs in to Docker Hub with the `DOCKERHUB_TOKEN` secret and pushes `prantonia/cdebite-pipeline:<git sha>` and `:latest` ([on Docker Hub](https://hub.docker.com/r/prantonia/cdebite-pipeline)).

### Using the published image

The image is public on Docker Hub and holds **no secrets or configuration**, so anyone can pull it, but it needs settings and credentials at run time:

1. `docker pull prantonia/cdebite-pipeline:latest`
2. Copy `.env.example` to `.env`, fill it in, and set `AIRFLOW_IMAGE=docker.io/prantonia/cdebite-pipeline:latest`
3. Give it a Google identity with access to the project (impersonation of `sa-pipeline`, as in [Running locally](#running-locally), or the VM's own service account)
4. `docker compose up -d` (with `docker-compose.yml` from this repo)

The image is built for `linux/amd64`. Apple Silicon Macs run it through emulation, which is slower.

## Security and governance

- **No secrets in Git.** `.env`, `.env.vm`, `*.tfvars`, Terraform state and key files are git-ignored. Secrets live in Secret Manager (ours) or SSM (the client's).
- **No service-account key files anywhere.** Laptops use impersonation and the VM uses its attached identity. The only stored credential is the Docker Hub token, kept as a GitHub Secret.
- **Least privilege:**
  - `sa-pipeline` writes only `raw` and `ops`, plus the lake bucket.
  - `sa-dbt` reads `raw` and writes only the dbt datasets.
- **Network.** The VM has no public IP, ingress is IAP SSH only, and the UI is on localhost.
- **Containers.** Airflow runs as a non-root user (your UID or `airflow`; group 0 is the Airflow image convention) with `no-new-privileges`. Only the Docker engine runs as root, and on the VM it is used through `sudo`.
- **Reproducible builds.** Every directly installed package is pinned to an exact version: the pipeline libraries in `requirements.txt` (the versions Airflow 3.3.2 was tested with), the two Airflow providers in the Dockerfile, and dbt. Their own dependencies are resolved by pip within the ranges those packages declare.
- **PII:**
  - PII columns are tagged in the dbt YAML and the data dictionary.
  - Marts carry a hashed email and the email domain, not the raw email.
  - Deleted users have their PII blanked.
  - `raw` and `staging` are marked restricted.
- **Data residency.** All storage is in europe-west3. The source data is in eu-central-1 (also Frankfurt).
- **Audit.** Every task run is written to `ops.ingestion_audit`. BigQuery and GCS keep their own audit logs.
- **Cost guard.** dbt has `maximum_bytes_billed` set to 10 GB per query.

## Cost

| Item | Monthly estimate |
|---|---|
| BigQuery storage + queries | ~€0 (free tier: 10 GB storage, 1 TB queries) |
| GCS lake (< 1 GB) and Terraform state | < €0.10 |
| Docker Hub public repository (image hosting and pulls) | Free |
| Secret Manager (4 secrets) | ~€0.25 |
| S3 → GCS transfer (~14 MB total, then a few MB/day) | < €0.01 |
| **Laptop only** (VM off) | **< €1** |
| e2-medium VM + 20 GB disk + Cloud NAT, if left running | ~€25–€60 (VM ~€25–30 plus NAT ~€30; stop both when not demoing) |

These are rough estimates from list prices. Check them against the budget alert in the GCP console.

## Assumptions

Where the source documentation was silent, the questions went to CDEBite on Slack. Answers are marked *(confirmed)*.

- **Time zones.** Source timestamps are UTC, including the Google Sheets *(confirmed)*. Peak hours and "day" are measured in Lisbon local time (`Europe/Lisbon`).
- **Late orders.** CDEBite has no defined threshold; with their agreement, an order counts as late when delivery takes more than **60 minutes** from creation. This is an analytical rule, set in `dbt_project.yml` (`late_delivery_threshold_mins`).
- **Restaurant names.** The `#1`, `#2`, … suffix is a generated number that keeps names unique, not an outlet number, and there is no brand grouping *(confirmed)*. `restaurant_id` is the only key.
- **Item categories.** `item_category` is recorded per order line and is not fixed per `item_name` *(confirmed)*, so there is no item dimension: name and category stay as attributes of `fct_order_items`.
- **Phone numbers** are US-format (country code 1) although CDEBite is Portuguese. They are normalised to 10-digit national numbers, not converted to `+351`: inventing a country code would make them look clean but be wrong.
- **Peak hours** are 12–14h and 19–22h local time, inferred from the order volume by hour (seed file, easy to change).
- **Commission** uses the restaurant contract valid on the order date. Open-ended contracts run until replaced.
- **Courier cost.** Shift base pay is pooled per city and local day, and shared across that day's delivered orders. Each order then adds the average peak bonus. Matching orders to individual shifts would distort margins, because most deliveries have no matching shift.
- **Google Sheets values** are loaded as text and typed in staging, so a badly typed cell fails a test instead of breaking the load.
- **Supabase deletes** cannot be seen from watermarks. A falling row count is flagged in the audit table as a warning.
- **Source freshness is warn-only.** The data is a fixed snapshot and change detection skips unchanged data, so an error threshold would fail every day. In production, `error_after` would come back.

## Design decisions

These came up in review; each is a deliberate choice for this project's size.

| Decision | Why | When it would change |
|---|---|---|
| **Star schema**, not snowflake | City, cuisine and vehicle type are tiny, static attributes. BigQuery is columnar, so repeating them costs almost nothing, and analysts get one join instead of a chain. | A conformed `dim_city` once cities gain attributes (region, delivery zones). |
| **No `dim_item`** | No product catalogue in the source, and the same item name has several categories and prices. | When CDEBite adds a menu table with item IDs. |
| **`order_status` stays in the fact** | A low-cardinality code is a degenerate dimension; a lookup table adds a join and saves nothing. | Several small flags per order → one junk dimension. |
| **Promo "ALL" as a bridge table** | One row per promo and city (first normal form), so eligibility is a plain join. `dim_promos` keeps the original rule. | — |
| **Natural keys** (source UUIDs) in dimensions | Simple at this scale; contract history has its own `contract_id` and validity dates. | Surrogate keys for more SCD Type 2 dimensions. |
| **Plain scripts called by the DAG**, not Airflow hooks | Airflow orchestrates, the scripts do the work: they run and test without Airflow. | Teams standardising on Airflow connections. |
| **dbt Core as one Airflow task** | 41 models build in about 6 minutes; `dbt build` skips everything downstream of a failure. | Astronomer Cosmos for per-model tasks and retries. |
| **One image for Airflow, extract and dbt** | One thing to build, push and deploy. | A separate small job image run by `DockerOperator`. |
| **Docker Hub (public) for the image**, not Artifact Registry | Free hosting and free public pulls, so reviewers can run the image; the image holds no secrets. Trade-off: CD uses a stored Docker Hub token instead of keyless Workload Identity Federation. | A private registry (Artifact Registry, already provisioned) for real client code. |
| **Two Compose files** | A shared base plus a laptop override, so the VM never mounts laptop code or credentials. | — |
| **Flat Terraform root module** | One environment and no reused blocks; resources split into files by topic. | Modules plus `environments/dev` and `prod` with separate GCP projects and state. |

## Findings

These come from a full dbt run on the data snapshot provided. The S3 events were rebuilt from the orders for this test. The final numbers come from the live pipeline in BigQuery.

- **Delivered orders lose money on average:** net contribution is about **−€8.38 per order** (−€104k in total). Courier cost (~€297k) is larger than commission (~€185k) plus delivery fees (~€43k).
- **By city:** Coimbra is worst (−29% margin), then Braga (−9%), Lisbon (−8.7%) and Porto (−5%).
- **Promo leakage:** about **€14.3k** of discounts went to orders outside the promo rules. LUNCH10 accounts for €4.5k, SAVE20 €4.0k, WEEKEND5 €3.6k, VIP25 €1.4k and WELCOME15 €0.8k (WELCOME15 was used 133 times by repeat customers).
- **Reconciliation:**
  - **Match:** sessions, payments, refunds (662) and cancellations (1,098 = payment failures).
  - **Mismatch:** 1,387 orders at restaurants marked inactive, 10,047 of 12,402 deliveries with no scheduled courier shift, and the promo excess above.

The management deck turns these into recommendations.

# Configure

The [Quick start](quickstart.md) runs with defaults. This page is for everything beyond that: where each setting lives, what each option does, **what it needs, what it creates by itself and what it cannot be combined with**, and what to do after you change one. When your settings are in place, go on to [Check that it works](verify.md).

You do not need to read it top to bottom. Pick the part you want to add (Spark, Kafka and Flink, Airflow, lineage, governance), find its row in the tables, and check what it needs.

## Where settings live

Settings sit in a few places, and only one of them needs a hand edit.

| Where | What it holds | Do you have to edit it? |
|---|---|---|
| `.env` | Connection values (host, instance id, API key, tokens), schema names, object store, Spark, Kafka and the optional parts. Copied from `.env.example`, ignored by git. | Only one value by hand: `WXD_OC_PASSWORD`. `bin/demo setup` fills almost everything else from the Presto connection JSON and from secrets on the cluster. |
| `watsonx_data/instance_details.json` | The Presto connection JSON you export from the watsonx.data user interface. Setup reads it. | Export it once, and again when the instance is re-provisioned. |
| `bin/demo` commands and flags | Which path or part runs: `bin/demo dbt`, `spark`, `ingest`, `streaming --silver`, `docker start metabase`, `governance`. | No file to edit. The choice of command is the choice of path. The tables below show them as *switches*. |
| Docker Compose profile `watsonxdata` | The three one-shot containers of the Kafka and Flink silver step. | No. `bin/demo streaming --silver` activates it. |
| Environment of a single call | `WXD_SKIP_PREFLIGHT=1 bin/demo dbt build` silences the preflight warnings for one run. | No, optional. |

There is no single "mode" setting. The only switch between two engines is the gold engine of the Kafka and Flink path: `CONFLUENT_GOLD_ENGINE` or the flag `--engine spark|datastage`.

!!! note "About the example file below"
    The file is embedded from `.env.example` with every cluster-specific or secret value replaced by `<your value>` or a placeholder. The tables list every variable with its default.

## Presets, switches and every option

The complete `.env` comes first, then ready-made presets, then one table per topic.


This section is generated from `docs/options.yml`, so it always matches the code. Start with a preset, then look up single options in the tables.

<!-- options:start (written by scripts/options-doc.py, do not edit by hand) -->
### The file .env { #full-env-example }

Copy the example once. Your copy is ignored by git.

```bash
cp .env.example .env
```

This is the whole file. A line that starts with `#` is switched off: remove the `#` to use it.

```bash title=".env.example"
# Copy this file to .env and replace placeholders with your values.
# Do NOT commit .env.
#
# ─── BARE MINIMUM TO RUN ───────────────────────────────────────────────────────
# 1. Export the Presto connection JSON from the watsonx.data UI and save it as:
#      watsonx_data/instance_details.json
#
# 2. Set the ONE value the script cannot auto-discover:
#      WXD_OC_PASSWORD=<your value>
#
# 3. Run:
#      python3 scripts/00a_prepare_watsonx_env.py --oc-login --fetch-tokens
#
#    This single command:
#      • Logs into OpenShift  (oc login)
#      • Derives all ~40 URLs and config values from the JSON + OCP secrets
#      • Writes CA cert to  certs/watsonxdata-ca.pem
#      • Reads MinIO / PG / WXD_CPD_PASSWORD secrets from OCP
#      • Fetches WXD_API_KEY + WXD_SPARK_BEARER_TOKEN via the CPD auth API
#
# ─── OTHER OPTIONS ─────────────────────────────────────────────────────────────
#   --dry-run         show what would change, write nothing
#   --overwrite       also replace existing non-placeholder values
#   --no-oc           skip OpenShift secret discovery (MinIO, PG password)
#   --oc-login        run oc login automatically (requires WXD_OC_PASSWORD below)
#   --fetch-tokens    auto-derive WXD_API_KEY + WXD_SPARK_BEARER_TOKEN
#   --presto-json     path to a different Presto connection JSON
#   --spark-json      path to a Spark engine connection JSON
#
# ─── LEGEND ────────────────────────────────────────────────────────────────────
# # AUTO    — written automatically by scripts/00a_prepare_watsonx_env.py (safe to leave blank)
# # MANUAL  — must be set by you; the script only sets a safe default
# # SECRET  — must be set by hand; the script NEVER writes or overwrites this

# Presto / dbt connection.
# Find these values in the watsonx.data connection JSON or in the Presto engine
# details page. For API-key auth, the Presto user is usually:
# ibmlhapikey_<software-hub-username>
WXD_CPD_USERNAME=<your value>
WXD_USER=<your value>
# SECRET — paste your Software Hub API key here. It is NOT in the connection
# JSON; scripts/00a_prepare_watsonx_env.py never writes it. Generate it in the Software Hub
# console under Profile and settings -> API key.
WXD_API_KEY=<your value>
WXD_CATALOG=iceberg_data                              # AUTO: default
# dbt medallion schemas: dbt_demo_{raw,bronze,silver,gold}
WXD_SCHEMA=dbt_demo                                   # AUTO: default
# cpdctl native-ingest raw landing (consumed by the Spark pipeline).
WXD_INGEST_SCHEMA=spark_demo_cpdctl_raw               # AUTO: default
WXD_HOST=<your value>
WXD_PORT=443                                          # AUTO: from JSON engine_port
WXD_INSTANCE_ID=<your value>
WXD_PRESTO_ENGINE_ID=<your value>
WXD_SSL_VERIFY=certs/watsonxdata-ca.pem               # AUTO: cert written by script
WXD_GOLD_MATERIALIZED=view                            # AUTO: default

# IBM Software Hub / CPD endpoints.
# WXD_CPD_HOST comes from the Software Hub route. The Spark endpoint is shown
# on the watsonx.data Spark engine details page.
WXD_CPD_HOST=<your value>
WXD_CPD_AUTH_URL=<your value>
WXD_CPD_PASSWORD=<your value>
WXD_OPENSHIFT_CONSOLE=<your value>
WXD_OPENSHIFT_API=<your value>

# CPD project that owns the demo's connections and assets. Looked up by name;
# scripts/10b_provision_pg_reporting.sh CREATES it if it does not exist (pass
# --no-create-project to opt out, or --project-id <GUID> to target one directly).
WXD_CPD_PROJECT=ibmas-dlh-medallion-project
WXD_CPD_CATALOG=ibmas-dlh-medallion-catalog
WXD_CPD_CONNECTION=ibmas-watsonx-data-presto-con
WXD_CPD_DSD=ibmas-watsonx-data-presto-dsd
WXD_CPD_MDI=ibmas-dlh-medallion-mdi
WXD_CPD_MDE=ibmas-dlh-medallion-mde
WXD_CPD_PG_CONNECTION=ibmas-reporting-postgres-con
WXD_CPD_PG_DSD=ibmas-reporting-postgres-dsd

# Optional: override the three medallion namespaces.
# WXD_BRONZE_SCHEMA=dbt_demo_bronze
# WXD_SILVER_SCHEMA=dbt_demo_silver
# WXD_GOLD_SCHEMA=dbt_demo_gold

# Optional: pin dbt + cpdctl schemas to an explicit location. Leave UNSET to use the
# catalog default warehouse (bucket root) — this matches where the watsonx.data Spark
# engine is forced to write (it ignores per-schema locations), keeping all engines
# uniform at bucket root. Only takes effect when a schema is first created; use
# `python scripts/01_bootstrap_watsonxdata.py --recreate` to relocate existing schemas.
# WXD_SCHEMA_LOCATION_BASE=s3a://iceberg-bucket/dbt_demo

# Optional Spark-only demo schemas. These intentionally do not overlap dbt schemas.
# Spark uses the same CSV files and medallion transformations, but writes to
# spark_demo_* schemas so customers can compare both approaches side by side.
WXD_SPARK_CATALOG=iceberg_data                        # AUTO: default
WXD_SPARK_SCHEMA=spark_demo                           # AUTO: default
WXD_SPARK_ENGINE_ID=<your value>
# Reference only (not read by any script — the code uses WXD_SPARK_APPLICATIONS_ENDPOINT
# below). Kept for humans who want the engine's base URL at a glance.
WXD_SPARK_ENGINE_ENDPOINT=<your value>
WXD_SPARK_APPLICATIONS_ENDPOINT=<your value>
WXD_SPARK_ASSET_BUCKET=iceberg-bucket                 # AUTO: default
WXD_SPARK_ASSET_PREFIX=spark_demo                     # AUTO: default
WXD_SPARK_APPLICATION=s3a://iceberg-bucket/spark_demo/app/load_medallion_demo.py  # AUTO: derived
WXD_SPARK_INPUT_BASE=s3a://iceberg-bucket/spark_demo/raw                          # AUTO: derived
WXD_SPARK_DRY_RUN=true                                # AUTO: default
# WXD_SPARK_BRONZE_SCHEMA=spark_demo_bronze
# WXD_SPARK_SILVER_SCHEMA=spark_demo_silver
# WXD_SPARK_GOLD_SCHEMA=spark_demo_gold

# Optional: needed only if you upload assets from your workstation to MinIO/S3.
# The MinIO internal endpoint is visible in watsonx.data storage details. In
# this environment the OpenShift service has no external route, so a workstation
# normally uses oc port-forward locally:
# oc -n cpd-instance port-forward svc/ibm-lh-lakehouse-minio-svc 19000:9000
WXD_OBJECT_STORE_INTERNAL_ENDPOINT=http://ibm-lh-lakehouse-minio-svc.cpd-instance.svc.cluster.local:9000  # AUTO: derived
WXD_OBJECT_STORE_ENDPOINT=http://127.0.0.1:19000      # AUTO: default (port-forward)
# You can set these manually, or let scripts/03a_upload_spark_assets.py read them
# from the OpenShift secret below when you are logged in with oc.
# WXD_OBJECT_STORE_ACCESS_KEY=<minio-access-key>      # AUTO: oc secret ibm-lh-minio-secret
# WXD_OBJECT_STORE_SECRET_KEY=<minio-secret-key>      # AUTO: oc secret ibm-lh-minio-secret
WXD_OBJECT_STORE_REGION=us-east-1                     # AUTO: default
WXD_OBJECT_STORE_SSL_VERIFY=false                     # AUTO: default
WXD_OBJECT_STORE_AUTO_PORT_FORWARD=true               # AUTO: default
WXD_OBJECT_STORE_SERVICE=ibm-lh-lakehouse-minio-svc   # AUTO: default
WXD_OBJECT_STORE_SERVICE_PORT=9000                    # AUTO: default
WXD_OPENSHIFT_NAMESPACE=cpd-instance                  # AUTO: derived from WXD_CPD_HOST
# Optional: pin the oc kubeconfig context for all oc calls (secret read +
# port-forward). Leave unset to use the current context. Set it so a stray
# default context can't point the uploader at the wrong cluster.
# WXD_OPENSHIFT_CONTEXT=admin
WXD_OBJECT_STORE_SECRET_NAME=ibm-lh-minio-secret      # AUTO: default
WXD_OBJECT_STORE_ACCESS_KEY_NAME=LH_S3_ACCESS_KEY     # AUTO: default
WXD_OBJECT_STORE_SECRET_KEY_NAME=LH_S3_SECRET_KEY     # AUTO: default

# ---------------------------------------------------------------------------
# PostgreSQL reporting (ibmas_reporting database + schema)
#
# These values are written automatically by:
#   bash scripts/10b_provision_pg_reporting.sh
#
# That script creates a dedicated Crunchy PostgresCluster ('ibmas-reporting'),
# then the ibmas_reporting database + schema + ibmas_reporting_user, and writes
# all PG_* vars below back into .env.  Run it ONCE before scripts/10c_pg_reporting.py.
#
# The read-write Service is named <cluster>-primary (Crunchy naming — NOT -rw,
# which is CloudNativePG/EDB).  The script auto-detects it and overwrites PG_HOST.
#
# From a workstation (when not running inside the cluster), open a tunnel first:
#   oc -n cpd-instance port-forward svc/ibmas-reporting-primary 15432:5432
# then override: PG_HOST=localhost  PG_PORT=15432
# Keep PG_SSL_MODE=require even over the tunnel — TLS terminates at Postgres,
# not at the port-forward.
# ---------------------------------------------------------------------------
PG_HOST=ibmas-reporting-primary.cpd-instance.svc.cluster.local  # AUTO: derived (<cluster>-primary.<namespace>.svc.cluster.local)
PG_PORT=5432                                           # AUTO: default
PG_DATABASE=ibmas_reporting                            # AUTO: default
PG_USER=ibmas_reporting_user                           # AUTO: default
# SECRET — auto-generated by scripts/10b_provision_pg_reporting.sh; also read from oc secret ibmas-reporting-creds.
PG_PASSWORD=<your value>
# Must stay 'require': Crunchy PGO generates a pg_hba.conf that permits regular
# users over 'hostssl' only, so sslmode=disable is rejected outright with
# "no pg_hba.conf entry for host ..., SSL off".
PG_SSL_MODE=require                                    # AUTO: default (PGO permits hostssl only)
# Source gold schema to mirror into the reporting tables (matches WXD_GOLD_SCHEMA).
PG_GOLD_SCHEMA=dbt_demo_gold                           # AUTO: default
# Target schema inside PG_DATABASE (created by scripts/10b_provision_pg_reporting.sh + scripts/10c_pg_reporting.py init).
PG_REPORTING_SCHEMA=ibmas_reporting                    # AUTO: default

# ---------------------------------------------------------------------------
# Spark REST authentication — REQUIRED before submitting a Spark job
#
# The Spark engine REST API requires a short-lived CPD bearer token.
# Tokens expire after ~12 hours; you MUST refresh before every submit session.
#
# HOW TO GET A FRESH TOKEN (run this before scripts/03b_submit_spark_application.py):
#
#   python scripts/00b_get_token.py --export
#
# That script authenticates using WXD_API_KEY + WXD_CPD_USERNAME above, hits
# WXD_CPD_AUTH_URL, and writes the new token directly into .env as
# WXD_SPARK_BEARER_TOKEN. You only need to run it once per session (~12 h).
#
# To check the current token's remaining lifetime without refreshing:
#   python scripts/refresh_token.py --check
#
# If you see HTTP 401 from scripts/03b_submit_spark_application.py, your token has expired.
# Re-run scripts/00b_get_token.py --export and submit again.
# ---------------------------------------------------------------------------
# SECRET — auto-written by: python scripts/00b_get_token.py --export
WXD_SPARK_BEARER_TOKEN=<your value>

# Optional ZenApiKey auth fallback (rarely needed — use
# scripts/00b_get_token.py --export instead to populate WXD_SPARK_BEARER_TOKEN above).
# WXD_ZEN_API_KEY=<your value>

# ---------------------------------------------------------------------------
# Metabase (BI) — 02-metabase/compose.yaml
# Metabase REUSES the WXD_* Presto values above (host, user, API key, catalog,
# instance id, CA cert); nothing is duplicated. The first-run provisioner
# creates the admin login and the Presto data source automatically so the
# `iceberg_data` tables are browsable immediately.
#
# NOTE: Metabase rejects trivially-common passwords, so the literal admin/admin
# used by Airflow is NOT accepted — these defaults are the closest equivalent.
MB_SETUP_EMAIL=admin@admin.com
MB_SETUP_PASSWORD=admin12345
MB_SITE_NAME=watsonx.data medallion demo
MB_DB_NAME="watsonx.data (Presto)"
# Optional: pin Metabase to a single schema under the catalog. Leave UNSET to
# browse every schema in iceberg_data (dbt_demo_*, spark_demo_*, spark_demo_cpdctl_raw).
# WXD_METABASE_SCHEMA=dbt_demo_gold

# ---------------------------------------------------------------------------
# OpenLineage ❶  dbt lineage  ──  MAC / LOCAL DOCKER ONLY
#
# OPENLINEAGE_URL is read by scripts/02_dbt_env.sh, which calls
# scripts/emit_openlineage_events.py after every successful dbt run.
# dbt runs on YOUR LAPTOP — so this URL must be reachable from the Mac.
#
# Setup:
#   cd openlineage-marquez && docker compose up -d marquez-api marquez-web
#   Web UI: http://localhost:3001
#   (Port 5010, not 5000: macOS AirPlay/Control-Center occupies 5000;
#    OrbStack reserves 5001-5003)
#
# HOW TO USE:
#   1. docker compose up -d  (inside openlineage-marquez/)
#   2. bash scripts/02_dbt_env.sh run --select bronze
#   3. http://localhost:3001 → Namespaces → dbt_demo → any model → Lineage tab
#
# HOW TO DISABLE: comment out OPENLINEAGE_URL.
#   02_dbt_env.sh falls back to plain `dbt` — zero overhead.
#
OPENLINEAGE_URL=http://localhost:5010          # ← Mac only — local Docker Compose
OPENLINEAGE_NAMESPACE=dbt_demo                 # Marquez namespace shown in UI

# ---------------------------------------------------------------------------
# OpenLineage ❷  Spark lineage  ──  OPENSHIFT / IN-CLUSTER ONLY
#
# OPENLINEAGE_SPARK_URL is injected as spark.openlineage.transport.url into
# every Spark job submitted via scripts/03b_submit_spark_application.py.
# Spark executor PODS run INSIDE cpd-instance — they POST directly to the
# K8s ClusterIP service (HTTP, no TLS, no ingress router hop).
#
# This URL is NEVER used by dbt or any Mac-side script.
# It is NEVER reachable from your laptop — do not try to curl it locally.
#
# Marquez is deployed in cpd-instance via Helm:
#   See openlineage-marquez/ocp/install-marquez-ocp.sh
#   Web UI (from browser via OCP Route):
#     https://marquez-web.apps.<cluster-domain>
#
OPENLINEAGE_SPARK_URL=http://marquez.cpd-instance.svc.cluster.local:5000  # in-cluster K8s ClusterIP
OPENLINEAGE_SPARK_NAMESPACE=watsonxdata-spark  # Marquez namespace for Spark jobs
# OPENLINEAGE_SPARK_ENABLED=false              # set to disable Spark injection
# OPENLINEAGE_SPARK_JAR_VERSION=1.32.0         # pin openlineage-spark_2.12 Maven version

# Optional: OpenMetadata dbt artifact publishing.
# OpenMetadata reads dbt Core artifacts to show dbt models, lineage, tags, and
# test results in its UI. Local artifacts are staged under 07-openmetadata/openmetadata/dbt-artifacts.
WXD_DBT_ARTIFACT_DIR=07-openmetadata/openmetadata/dbt-artifacts
WXD_DBT_ARTIFACT_BUCKET=iceberg-bucket
WXD_DBT_ARTIFACT_PREFIX=openmetadata/dbt-artifacts/dbt_demo

# ---------------------------------------------------------------------------
# Optional: Databand (IBM Data Observability) dbt-run tracking — dbt only,
# no Airflow involved (Airflow-DAG-level tracking was tested and found broken
# on Airflow 3.x, see airflow/README.md). Off by default (unset
# DBND__CORE__DATABAND_URL = no-op). Fill in both values from your Databand
# tenant (Profile / access-token page), then:
#   python3 scripts/report_dbt_to_databand.py --dry-run   # validate, no side effects
#   python3 scripts/report_dbt_to_databand.py              # actually send
# See README.md "Databand (optional dbt run tracking)" for details.
# DBND__CORE__DATABAND_URL=<your value>
# SECRET — Databand access token (Profile -> API tokens in the Databand UI).
# DBND__CORE__DATABAND_ACCESS_TOKEN=<your value>

# ---------------------------------------------------------------------------
# Confluent Streaming Stack (04-confluent-streaming/confluent/ folder)
# Fourth approach alongside dbt, Spark, and cpdctl — Kafka + Flink + Iceberg.
#
# PREREQUISITE — run once to create the OpenShift Route that exposes MinIO to Docker:
#   bash 04-confluent-streaming/confluent/scripts/expose_minio_route.sh
# The script prints the Route URL; paste it as WXD_OBJECT_STORE_ENDPOINT below.
# Without this Route, Flink cannot reach iceberg-bucket from inside Docker.
#
# After running the Route script, WXD_OBJECT_STORE_ENDPOINT (already defined above)
# must be updated to the MinIO OpenShift Route URL. The Route uses edge TLS termination
# but the expose_minio_route.sh script also patches insecureEdgeTerminationPolicy=Allow
# so that Docker containers (which cannot verify the cluster CA) can use plain HTTP:
#   WXD_OBJECT_STORE_ENDPOINT=http://ibm-lh-minio-route-cpd-instance.apps.<cluster-domain>
# NOTE: insecureEdgeTerminationPolicy=Allow is already set — HTTP access is enabled.
#
# New credentials needed only for the Confluent path:
# ---------------------------------------------------------------------------

# OpenShift login credentials (used by --oc-login and expose_minio_route.sh).
#
# WXD_OC_USER is auto-set to 'kubeadmin' on first run — override if needed.
WXD_OC_USER=kubeadmin                                  # AUTO: default kubeadmin
#
# WXD_OC_PASSWORD is the ONLY value you must set manually.
# The kubeadmin password cannot be auto-discovered (it is bcrypt-hashed in OCP).
WXD_OC_PASSWORD=<your value>
#
# Advanced: pin a kubeconfig context instead of password-based login:
# WXD_OPENSHIFT_CONTEXT=admin
#
# Advanced: use a bearer token instead (generate with: oc whoami -t):
# WXD_OC_TOKEN=<your value>

# Iceberg schema for Flink-written silver tables (default: confluent_demo_silver).
# Tables land in iceberg_data.confluent_demo_silver.confluent_silver_* after
# register_table. Only CONFLUENT_SILVER_SCHEMA and the oc login vars above are
# new — all other Confluent services reuse existing WXD_* vars above.
CONFLUENT_SILVER_SCHEMA=confluent_demo_silver

# Iceberg REST catalog URL used by confluent-prep (Phase B) to discover
# metadata_location before calling register_table. Override only if you run
# prep_iceberg_schemas.py outside Docker (default points to container name).
# ICEBERG_REST_URL=http://confluent-iceberg-rest:8181

# ---------------------------------------------------------------------------
# Confluent GOLD layer (NEW — closes the 3-way parity loop)
#
# Flink writes the SILVER tables (confluent_demo_silver). The GOLD marts on top
# are built afterwards by a separate engine and land in their OWN schema so they
# sit next to dbt's gold_* and Spark's spark_gold_* marts for side-by-side
# comparison. The three Confluent gold marts are:
#     confluent_gold_daily_sales
#     confluent_gold_category_performance
#     confluent_gold_customer_360
# They use the EXACT same business logic as dbt's gold models (dbt is the
# source of truth) so all four approaches must produce identical numbers.
# ---------------------------------------------------------------------------

# Iceberg schema that holds the Confluent gold marts (default: confluent_demo_gold).
CONFLUENT_GOLD_SCHEMA=confluent_demo_gold

# Which engine BUILDS the Confluent gold marts. Both options read the same
# confluent_demo_silver tables and write the same confluent_demo_gold marts —
# this var only chooses HOW the work runs, so a demo can compare the two:
#   spark      — (default) a watsonx.data Spark job runs the gold SQL. Fast to
#                set up, code-first, reuses the existing Spark engine + assets.
#   datastage  — IBM DataStage flow runs the same logic as a visual, no-code ETL
#                pipeline in the CPD project (see WXD_DATASTAGE_* below). Shows
#                the "enterprise GUI ETL" story against the same data.
CONFLUENT_GOLD_ENGINE=spark

# Confluent Schema Registry URL. Two different values depending on WHERE the
# caller runs (this is a common gotcha):
#   - From your workstation / host shell  → use the published host port below.
#   - From INSIDE a Docker service on the confluent compose network
#                                         → use http://confluent-schema-registry:8081
# Scripts that run on the host use this var; in-container services should use
# the internal name instead.
SCHEMA_REGISTRY_URL=http://localhost:28081

# DataStage project (only used when CONFLUENT_GOLD_ENGINE=datastage). This is an
# existing CPD project that already contains the gold ETL flow. The project is
# addressed by its stable GUID; the human-readable name is kept for reference.
# Auth reuses WXD_API_KEY + WXD_CPD_USERNAME (<cpd-admin-user>) and the WXD_CPD_HOST above.
WXD_DATASTAGE_PROJECT_ID=<your value>
WXD_DATASTAGE_PROJECT_NAME=ibmas-dlh-medallion-project           # AUTO: default

# ---------------------------------------------------------------------------
# Cluster reference (current demo environment — EXAMPLE values, override for
# your cluster)
#
# These document the ONE cluster this demo was last run against. They are
# EXAMPLES: nothing in the code hardcodes them — every script reads hosts/users
# from the WXD_* vars above. Change them (or the vars above) to point at your
# own watsonx.data / IBM Software Hub cluster.
#
# There are TWO different networks to keep straight:
#
#   1. EXTERNAL network (from your laptop, over the internet/VPN):
#        - Bastion / jump host IP : <ip-address>
#            The SSH jump box used to reach the OpenShift cluster from outside.
#            You 'ssh <cpd-admin-user>@<ip-address>' (or tunnel through it) to get oc
#            access. This is a raw IP because it lives outside cluster DNS.
#        - MinIO OpenShift Route  : the externally-reachable HTTP URL created by
#            04-confluent-streaming/confluent/scripts/expose_minio_route.sh. This is how Docker/Flink
#            on your laptop reach the object store. Example value (also set as
#            WXD_OBJECT_STORE_ENDPOINT above when the Route exists):
#              http://ibm-lh-minio-route-cpd-instance.apps.<cluster-domain>
#
#   2. IN-CLUSTER network (DNS names under the cluster's app domain):
#        - Cluster app domain     : apps.<cluster-domain>
#            The wildcard domain every OpenShift Route/service hostname hangs
#            off (e.g. the Presto host WXD_HOST, the CPD host WXD_CPD_HOST, the
#            console and API endpoints above all end in this domain). Resolvable
#            once you are on the cluster network / VPN.
#        - In-cluster MinIO svc   : ibm-lh-lakehouse-minio-svc.cpd-instance.svc.cluster.local:9000
#            Only reachable from INSIDE the cluster (see
#            WXD_OBJECT_STORE_INTERNAL_ENDPOINT above).
#
#   Login user: <cpd-admin-user>
#        The IBM Software Hub / CPD admin user for this environment. It is the
#        value of WXD_CPD_USERNAME above and the SSH user on the bastion. Its
#        API key (WXD_API_KEY) authenticates Presto, Spark, and DataStage calls.
#
# WHICH VARS ARE EXTERNAL vs IN-CLUSTER:
#   External-network facing : WXD_HOST, WXD_CPD_HOST, WXD_CPD_AUTH_URL,
#       WXD_OPENSHIFT_CONSOLE, WXD_OPENSHIFT_API, WXD_OBJECT_STORE_ENDPOINT
#       (MinIO Route), SCHEMA_REGISTRY_URL, the bastion IP — all reached from
#       your laptop.
#   In-cluster only         : WXD_OBJECT_STORE_INTERNAL_ENDPOINT, the
#       *.svc.cluster.local service names, the in-container
#       confluent-schema-registry:8081 / confluent-iceberg-rest:8181 names.
# ---------------------------------------------------------------------------
# CLUSTER_BASTION_HOST=<your value>
# CLUSTER_APP_DOMAIN=<your value>
```

### Try it: the configurator

Switch options on and off. It shows the `.env` lines and the start command, switches on what an option needs, lists what gets created for you, and warns about options that do not work together.

<div id="configurator" data-src="../assets/options.json">The configurator needs JavaScript. The tables below list every option.</div>

### Presets

Ready-made combinations. Each one lists what to set and the command to run.

=== "dbt path only (default)"

    The core. dbt loads the four CSV files as seeds and builds bronze, silver and gold in watsonx.data. No Docker is needed. This is the quick start.

    ```bash
    bin/demo setup && bin/demo dbt seed && bin/demo dbt build
    ```

=== "+ Spark"

    dbt plus the Spark path. The dry run must be switched off, otherwise nothing is submitted.

    ```bash
    RUN_SPARK=true
    WXD_SPARK_DRY_RUN=false
    ```

    ```bash
    bin/demo setup && bin/demo spark
    ```

=== "+ Confluent / Flink"

    dbt plus Kafka and Flink for silver and a Spark job for the Confluent gold marts.

    ```bash
    PART_STREAMING=true
    FLAG_PROFILE_WATSONXDATA=true
    PART_STREAMING_SILVER=true
    PART_STREAMING_GOLD=true
    WXD_SPARK_DRY_RUN=false
    ```

    ```bash
    bin/demo setup && bin/demo streaming && bin/demo streaming --silver && bin/demo streaming --gold --engine spark
    ```

=== "+ DataStage"

    The DataStage medallion flows (separate from bin/demo). They read dbt_demo_raw, so run the seed first.

    ```bash
    RUN_DATASTAGE=true
    ```

    ```bash
    bin/demo setup && bin/demo dbt seed && python scripts/datastage/create_medallion_flows_v2.py --create --run
    ```

=== "+ Airflow orchestration"

    dbt plus the Airflow DAGs that run dbt and Spark every hour.

    ```bash
    PART_AIRFLOW=true
    ```

    ```bash
    bin/demo setup && bin/demo docker build && bin/demo docker start airflow
    ```

=== "+ lineage and governance"

    Marquez lineage for dbt, the OpenMetadata catalog and the IBM Knowledge Catalog governance model.

    ```bash
    PART_LINEAGE=true
    PART_CATALOG=true
    RUN_GOVERNANCE=true
    ```

    ```bash
    bin/demo setup && bin/demo docker start lineage && bin/demo dbt build && bin/demo catalog && bin/demo governance --dry-run && bin/demo governance
    ```

=== "Full"

    Everything above, plus Metabase and the reporting database. Heavy: plan for a large machine (not measured).

    ```bash
    PART_METABASE=true
    PART_AIRFLOW=true
    PART_LINEAGE=true
    PART_CATALOG=true
    PART_STREAMING=true
    FLAG_PROFILE_WATSONXDATA=true
    PART_STREAMING_SILVER=true
    PART_STREAMING_GOLD=true
    RUN_SPARK=true
    RUN_INGEST=true
    RUN_GOVERNANCE=true
    RUN_PG_REPORTING=true
    WXD_SPARK_DRY_RUN=false
    ```

    ```bash
    bin/demo setup && bin/demo docker build && bin/demo docker start && bin/demo dbt build && bin/demo spark && bin/demo ingest --wait && bin/demo streaming --silver && bin/demo streaming --gold && bin/demo governance && bin/demo validate
    ```

### Every option, by topic

*Required* means the project does not work until you set it. *Default* is what runs when the line is missing or empty. *Relations* say what an option needs, what it creates for you and what it cannot be combined with.

#### Parts and paths (bin/demo switches)

Nothing in this table is a line in `.env`. These are the commands and the compose profile that decide what runs. The dbt path always works on its own; every other row adds one part. Docker is only needed for the parts marked as containers.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `bin/demo docker start metabase` | optional | none | `true` | The Metabase dashboard on port 3000, with its own Postgres and a one-shot provisioner that builds the Presto data source and three charts. **On:** Metabase starts and the provisioner creates the admin login and the Presto data source from your WXD_* values. **Off:** No dashboard. Nothing else depends on it, except the OpenMetadata pass that reads BI lineage from Metabase, which is then skipped. | **Needs** `WXD_API_KEY`, `MB_SETUP_PASSWORD`<br>**Also needs** Docker with Compose v2; dbt Gold tables already built<br>**Creates** volume metabase-postgres-data; Metabase admin login and Presto data source |
| `bin/demo docker start airflow` | optional | none | `true` | Airflow 3 on port 8082 with two hourly DAGs, one for dbt and one for Spark. Both are created paused. **On:** Airflow starts (init, API server, scheduler, DAG processor) and the DAGs appear in the UI. Login is the lab default admin / admin. **Off:** No orchestration. You run every step by hand with bin/demo. | **Needs** `WXD_API_KEY`<br>**Also needs** Docker with Compose v2; bin/demo docker build once (builds the Airflow image)<br>**Creates** volumes airflow-postgres-data, airflow-logs, airflow-plugins; DAGs dbt_medallion_hourly and spark_medallion_hourly (paused) |
| `bin/demo docker start lineage` | optional | none | `true` | A local Marquez (OpenLineage backend) with its web UI on port 3001 and API on 5010. **On:** Marquez starts. With OPENLINEAGE_URL set, every dbt seed, run, test, build or snapshot sends its lineage afterwards. **Off:** dbt runs as plain dbt, with no lineage and no overhead. | **Needs** `OPENLINEAGE_URL`<br>**Also needs** Docker with Compose v2<br>**Creates** volume marquez-db-data; namespace dbt_demo in Marquez after the first dbt run |
| `bin/demo docker start catalog` | optional | none | `true` | OpenMetadata (MySQL, Elasticsearch, server on 8585, its own ingestion Airflow on 8080). The command bin/demo catalog starts these containers itself and then runs the ingestion. **On:** The catalog starts. OM_FERNET_KEY is generated into .env on the first start. **Off:** No data catalog UI. | **Also needs** Docker with Compose v2; dbt artifacts from scripts/07a_prepare_openmetadata_dbt_artifacts.py for the dbt lineage pass<br>**Creates** OM_FERNET_KEY in .env; bind folder 07-openmetadata/openmetadata/docker-volume/db-data; volumes es-data and ingestion-volume-* |
| `bin/demo streaming` | optional | none | `true` | Bring up the Confluent stack: Kafka (KRaft, one node), Schema Registry, Kafbat UI, Iceberg REST, and Flink (job manager, task manager, SQL gateway). It also builds the Flink image, creates the MinIO route and the Java truststore, creates 8 topics and produces the 1704 seed rows. **On:** Seven containers start and the four raw topics hold the retail rows. bin/demo docker start streaming starts the containers only, without topics or seed. **Off:** No Kafka or Flink. | **Needs** `WXD_OBJECT_STORE_ENDPOINT`, `WXD_OBJECT_STORE_ACCESS_KEY`, `WXD_OBJECT_STORE_SECRET_KEY`<br>**Also needs** Docker with Compose v2 and about 6 GB of free memory (not measured: the Flink task manager alone is set to 3 GB); an oc session to create the MinIO route; internet access for the first Flink image build<br>**Creates** 8 Kafka topics (raw_customers, raw_products, raw_orders, raw_order_items and four silver_*); volume confluent-kafka-data; network confluent-network; OpenShift route ibm-lh-minio-route; certs/truststore.jks |
| `docker compose --profile watsonxdata up -d` | optional | none | `true` | The compose profile that holds the three one-shot containers confluent-schema-prep, confluent-flink-runner and confluent-prep. bin/demo streaming --silver activates it for you. **On:** The one-shot containers run once, create the Iceberg schemas, submit the Flink silver SQL and register the silver tables in watsonx.data. **Off:** The profile containers never start; the normal start leaves them out on purpose. | **Needs** `PART_STREAMING`<br>**Creates** schema confluent_demo_silver; tables confluent_silver_* in watsonx.data |
| `bin/demo streaming --silver` | optional | none | `true` | Run the Flink silver pipeline (Kafka raw topics to Iceberg silver tables). **On:** Silver tables appear in confluent_demo_silver. Flink jobs must be submitted again after a change of the object store values. **Off:** Only raw topics exist. | **Needs** `PART_STREAMING`, `FLAG_PROFILE_WATSONXDATA`, `CONFLUENT_SILVER_SCHEMA`<br>**Creates** schema confluent_demo_silver |
| `bin/demo streaming --gold` | optional | none | `true` | Build the three Confluent gold marts from the silver tables with the engine chosen by CONFLUENT_GOLD_ENGINE or --engine. **On:** Marts confluent_gold_daily_sales, confluent_gold_category_performance and confluent_gold_customer_360 appear in confluent_demo_gold. Check WXD_SPARK_DRY_RUN first. **Off:** No Confluent gold. | **Needs** `PART_STREAMING_SILVER`, `CONFLUENT_GOLD_SCHEMA`<br>**Also needs** with the spark engine: a registered Spark engine and WXD_SPARK_DRY_RUN=false, otherwise the step only prints its payload<br>**Creates** schema confluent_demo_gold; marts confluent_gold_* |
| `bin/demo streaming --gold --engine datastage` | optional | none | `true` | Build the Confluent gold marts with an IBM DataStage flow instead of a Spark job. Same as CONFLUENT_GOLD_ENGINE=datastage; the flag wins. **On:** The DataStage flow script runs instead of the Spark submit. **Off:** Spark builds the gold marts (default). | **Needs** `PART_STREAMING_GOLD`, `WXD_DATASTAGE_PROJECT_ID`<br>**Also needs** IBM DataStage in the CPD project; the script create_datastage_flow.py is a dry run by default (not verified end to end: start.sh passes no --apply) |
| `bin/demo spark` | optional | none | `true` | The Spark path. Uploads the PySpark job and the four CSV files to MinIO, then submits the job to the watsonx.data Spark engine and builds the gold views. **On:** Schemas spark_demo_bronze, spark_demo_silver and spark_demo_gold are filled by a Spark job. Needs WXD_SPARK_DRY_RUN=false, otherwise only the payload is printed. **Off:** No Spark layers. | **Needs** `WXD_SPARK_ENGINE_ID`, `WXD_SPARK_BEARER_TOKEN`, `WXD_OBJECT_STORE_ENDPOINT`<br>**Also needs** oc and a port-forward to MinIO (started by the script when WXD_OBJECT_STORE_AUTO_PORT_FORWARD=true); a registered Spark engine in watsonx.data<br>**Creates** schemas spark_demo_bronze, spark_demo_silver, spark_demo_gold; MinIO folders iceberg-bucket/spark_demo/app and iceberg-bucket/spark_demo/raw |
| `bin/demo ingest --wait` | optional | none | `true` | The cpdctl path. Native watsonx.data ingestion of the four CSV files into raw tables. Raw only: no silver, no gold. **On:** Raw tables appear in WXD_INGEST_SCHEMA. **Off:** No cpdctl ingestion. | **Needs** `WXD_INGEST_SCHEMA`<br>**Also needs** cpdctl on the PATH; the CSV files already in MinIO: run bin/demo spark or scripts/03a_upload_spark_assets.py first (bin/demo ingest does not upload)<br>**Creates** schema spark_demo_cpdctl_raw; cpdctl profile wxd-demo in ~/.cpdctl.config.json |
| `python scripts/datastage/create_medallion_flows_v2.py --create --run` | optional | none | `true` | The DataStage medallion path. Builds and runs DataStage flows that read dbt_demo_raw and write bronze, silver and gold. It is not wired into bin/demo. **On:** Flows are created in the CPD project and run. **Off:** No DataStage medallion. | **Needs** `WXD_API_KEY`<br>**Also needs** IBM DataStage in the CPD project; dbt_demo_raw loaded first (bin/demo dbt seed)<br>**Creates** schemas datastage_demo_bronze_v2, datastage_demo_silver_v2, datastage_demo_gold_v2 (fixed in the script); DataStage flows |
| `bin/demo governance` | optional | none | `true` | Provision the IBM Knowledge Catalog governance model from the CSV and JSON files in 08-governance (categories, classifications, business terms, data classes, reference data, rules). **On:** Artifacts are created and published in IBM Knowledge Catalog. Try --dry-run first. **Off:** No governance artifacts. | **Needs** `WXD_CPD_HOST`, `WXD_API_KEY`<br>**Also needs** IBM Knowledge Catalog (watsonx.data intelligence) on the cluster<br>**Creates** glossary categories, classifications, business terms, data classes, reference data and rules in IKC |
| `bash scripts/10b_provision_pg_reporting.sh` | optional | none | `true` | Provision the reporting Postgres database on the cluster and register it in the CPD project. python scripts/10c_pg_reporting.py init\|refresh then mirrors the dbt gold tables into it. **On:** The PG_* values are written back into .env and the CPD project is created if it is missing. **Off:** No reporting database. | **Needs** `WXD_CPD_PROJECT`, `PG_REPORTING_SCHEMA`<br>**Also needs** the Crunchy Postgres operator on the cluster; oc<br>**Creates** Crunchy PostgresCluster ibmas-reporting; Secret ibmas-reporting-creds; database and schema ibmas_reporting; the CPD project WXD_CPD_PROJECT when it does not exist |

#### Cluster and credentials

Almost everything here is written by `bin/demo setup` from the Presto connection JSON you export from watsonx.data and from secrets read with `oc`. The one value you must type is the OpenShift password. Values shown as *your value* are cluster-specific or secret and are never published.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_OC_PASSWORD` | **required** | *your value* | `<your kubeadmin password>` | The one value `bin/demo setup` cannot discover (the kubeadmin password is stored hashed on the cluster). It is used for `oc login`. | **Also needs** oc on the PATH |
| `WXD_OC_USER` | optional | `kubeadmin` | `kubeadmin` | OpenShift user for `oc login` and for the MinIO route script. |  |
| `WXD_OC_TOKEN` | optional | *your value* | `<oc-token>` | Use an OpenShift token (oc whoami -t) instead of user and password. Optional. |  |
| `WXD_OPENSHIFT_CONTEXT` | optional | none | `admin` | Pin the kubeconfig context for every oc call, so a stray default context cannot point the scripts at the wrong cluster. Unset means the current context. |  |
| `WXD_OPENSHIFT_API` | optional | *your value* | `https://api.cluster.example.com:6443` | The OpenShift API URL. Written by setup from oc whoami --show-server. The MinIO route script stops without it. |  |
| `WXD_OPENSHIFT_CONSOLE` | optional | *your value* | `https://console-openshift-console.apps.cluster.example.com/` | The OpenShift web console URL. Written by setup. Reference only. |  |
| `WXD_OPENSHIFT_NAMESPACE` | optional | `cpd-instance` | `cpd-instance` | The namespace of watsonx.data and the demo objects. Derived from WXD_CPD_HOST by setup. |  |
| `WXD_CPD_HOST` | optional | *your value* | `cpd-cpd-instance.apps.cluster.example.com` | The IBM Software Hub (CPD) route, without https. Written by setup from the connection JSON. |  |
| `WXD_CPD_AUTH_URL` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com/icp4d-api/v1/authorize` | The CPD authorize endpoint used to get a bearer token. Derived from WXD_CPD_HOST. |  |
| `WXD_CPD_USERNAME` | optional | *your value* | `<cpd-admin-user>` | The CPD user for token and API key calls. The demo supports the on-premises Software edition only, not SaaS. |  |
| `WXD_CPD_PASSWORD` | optional | *your value* | `<cpd-admin-password>` | The CPD user password. Setup reads it from the OpenShift secret and uses it to fetch the API key and token. Without it (and without oc) you must paste the API key yourself. | **Also needs** oc, to read it automatically |
| `WXD_USER` | optional | *your value* | `ibmlhapikey_<cpd-admin-user>` | The Presto principal. With API key login it is ibmlhapikey_ followed by the CPD user name. |  |
| `WXD_API_KEY` | optional | *your value* | `<software-hub-api-key>` | The Software Hub API key. It is the Presto password for dbt, Metabase, Airflow and all scripts. Every `bin/demo setup` rotates it. Rotating it invalidates the old key for every holder, so a second demo on the same CPD user breaks (see the last section of this page). | **Also needs** CPD user password or an API key you create in the Software Hub console |
| `WXD_ZEN_API_KEY` | optional | *your value* | `<software-hub-zen-api-key>` | Optional ZenApiKey fallback for authentication. Rarely needed; `python scripts/00b_get_token.py --export` is the normal way. |  |
| `WXD_CPD_API_KEY` | optional | none | `<alternate-api-key>` | Optional alternate credential read by the Spark submit and the governance script. |  |
| `WXD_CPD_BEARER_TOKEN` | optional | none | `<bearer-token>` | Optional bearer token read by the governance script instead of the API key. |  |
| `WXD_OPENSHIFT_TOKEN` | optional | none | `<oc-token>` | Token login for scripts/10b_provision_pg_reporting.sh. |  |
| `WXD_OPERATORS_NAMESPACE` | optional | `cpd-operators` | `cpd-operators` | The operators namespace, read by scripts/cpd_maintenance.sh. |  |
| `WXD_DISCOVERY_TIMEOUT` | optional | `20` | `40` | Seconds that `bin/demo setup` waits for each discovery call. |  |
| `WXD_DISCOVERY_RETRIES` | optional | `3` | `5` | How often setup repeats a discovery call. |  |
| `WXD_SKIP_PREFLIGHT` | optional | none | `1` | Set to 1 to silence the preflight warnings of bin/demo (missing .env, placeholder values, missing certificate). Without it a warning waits 5 seconds and never fails. |  |
| `WXD_SKIP_DOCKER_CHECK` | optional | none | `1` | Set to 1 to silence the Docker warning of the setup script. |  |
| `CLUSTER_BASTION_HOST` | optional | *your value* | `203.0.113.10` | Commented example in .env.example, documentation only. No code reads it. The scripts that need a bastion address read WXD_BASTION_IP. |  |
| `CLUSTER_APP_DOMAIN` | optional | *your value* | `apps.cluster.example.com` | Commented example in .env.example, documentation only. No code reads it. |  |
| `WXD_BASTION_IP` | optional | *your value* | `203.0.113.10` | Address of the SSH jump host. Read by scripts/check_hosts.py and by the MinIO route script, which can add a line to /etc/hosts (it uses sudo only when the route host does not resolve). |  |
| `WXD_CLUSTER_BASE_DOMAIN` | optional | *your value* | `cluster.example.com` | Base domain of the cluster, read by scripts/check_hosts.py. |  |
| `WXD_CLUSTER_APPS_DOMAIN` | optional | *your value* | `apps.cluster.example.com` | Apps domain of the cluster, read by scripts/check_hosts.py. |  |

#### Presto connection and dbt

These values are what dbt, Metabase, Airflow and the scripts use to reach the Presto engine. `bin/demo setup` fills them from the connection JSON.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_HOST` | optional | *your value* | `ibm-lh-lakehouse-presto-01-presto-svc.apps.cluster.example.com` | The Presto engine host. Written by setup from engine_host in the connection JSON. |  |
| `WXD_PORT` | optional | `443` | `443` | The Presto engine port. Written by setup from engine_port. |  |
| `WXD_INSTANCE_ID` | optional | *your value* | `<instance-id>` | The watsonx.data instance id, sent as the LhInstanceId header on every Presto call. |  |
| `WXD_PRESTO_ENGINE_ID` | optional | *your value* | `presto-01` | The Presto engine id. Part of the change fingerprint of `bin/demo setup`. |  |
| `WXD_SSL_VERIFY` | optional | `certs/watsonxdata-ca.pem` | `false` | Path to the CA certificate (written by setup), or true or false. Metabase and OpenMetadata build their Java truststore from this file. |  |
| `WXD_GOLD_MATERIALIZED` | optional | `view` | `table` | Looks like the switch for gold tables, but has no effect on the three gold models: each one pins its own materialization in its config block (gold_daily_sales is a table, gold_category_performance and gold_customer_360 are views). The variable only sets the project default for a gold model that has no config of its own. |  |
| `DBT_THREADS` | optional | `4` | `8` | Number of dbt threads, read by 01-dbt/profiles/profiles.yml. |  |
| `WXD_CATALOG` | optional | `iceberg_data` | `iceberg_data` | The Iceberg catalog every path writes to. |  |

#### Schemas (dbt and ingestion)

Each path writes to its own schemas in the same catalog, so the results can be compared. Overrides are commented in .env.example.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_SCHEMA` | optional | `dbt_demo` | `dbt_demo_alt` | The base name of the dbt schemas. dbt adds a layer suffix. | **Creates** schemas dbt_demo_raw, dbt_demo_bronze, dbt_demo_silver, dbt_demo_gold (by scripts/01_bootstrap_watsonxdata.py) |
| `WXD_RAW_SCHEMA` | optional | `dbt_demo_raw` | `my_raw` | Override the raw schema (where dbt seed writes). Default is the base name plus _raw. |  |
| `WXD_BRONZE_SCHEMA` | optional | `dbt_demo_bronze` | `my_bronze` | Override the bronze schema. Commented out by default. |  |
| `WXD_SILVER_SCHEMA` | optional | `dbt_demo_silver` | `my_silver` | Override the silver schema. Commented out by default. |  |
| `WXD_GOLD_SCHEMA` | optional | `dbt_demo_gold` | `my_gold` | Override the gold schema. Also read by the Postgres mirror, the reconcile script and the governance import scope. |  |
| `WXD_INGEST_SCHEMA` | optional | `spark_demo_cpdctl_raw` | `my_cpdctl_raw` | The raw landing schema of the cpdctl path. | **Creates** schema spark_demo_cpdctl_raw (through Presto) |
| `WXD_SCHEMA_LOCATION_BASE` | optional | none | `s3a://iceberg-bucket/dbt_demo` | Pin the dbt and cpdctl schemas to an explicit storage location. Leave it unset to use the catalog default (bucket root), which is where the Spark engine writes anyway. It only takes effect when a schema is first created; use `python scripts/01_bootstrap_watsonxdata.py --recreate` (drops the schemas) to move existing ones. |  |

#### Spark (path B)

The Spark path writes its own schemas and runs as a job on the watsonx.data Spark engine. The shipped default is a dry run, so a first `bin/demo spark` submits nothing.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_SPARK_DRY_RUN` | optional | `true` | `true` | Trap: this ships as true. With it, `bin/demo spark` and `bin/demo streaming --gold` (spark engine) print the payload and exit; nothing is submitted and no schema is filled. Set it to false before you expect results. **On:** Nothing is submitted. You see the JSON payload only. This also holds for the Spark gold step of the Confluent path. **Off:** The job is really submitted to the Spark engine and polled until it finishes. |  |
| `WXD_SPARK_CATALOG` | optional | `iceberg_data` | `iceberg_data` | Catalog for the Spark layers. |  |
| `WXD_SPARK_SCHEMA` | optional | `spark_demo` | `spark_demo_alt` | Base name of the Spark schemas; layers add _bronze, _silver and _gold. | **Creates** schemas spark_demo_bronze, spark_demo_silver, spark_demo_gold |
| `WXD_SPARK_BRONZE_SCHEMA` | optional | `spark_demo_bronze` | `my_spark_bronze` | Override the Spark bronze schema. Commented out by default. |  |
| `WXD_SPARK_SILVER_SCHEMA` | optional | `spark_demo_silver` | `my_spark_silver` | Override the Spark silver schema. Commented out by default. |  |
| `WXD_SPARK_GOLD_SCHEMA` | optional | `spark_demo_gold` | `my_spark_gold` | Override the Spark gold schema. Commented out by default. |  |
| `WXD_SPARK_ENGINE_ID` | optional | *your value* | `spark-01` | The Spark engine id. Written by setup from oc wxdengine. The code falls back to a fixed id when it is empty, which is probably not your engine. |  |
| `WXD_SPARK_ENGINE_ENDPOINT` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com/lakehouse/api/v3/spark_engines/spark-01` | Reference only. No script reads it. |  |
| `WXD_SPARK_APPLICATIONS_ENDPOINT` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com/lakehouse/api/v3/spark_engines/spark-01/applications` | The Spark REST endpoint the submit script calls. Derived by setup. |  |
| `WXD_SPARK_BEARER_TOKEN` | optional | *your value* | `<bearer-token>` | Short-lived (about 12 hours) CPD bearer token for the Spark REST API. Rewritten by every `bin/demo setup` and by `python scripts/00b_get_token.py --export`. HTTP 401 means it expired. | **Also needs** WXD_API_KEY and WXD_CPD_USERNAME to fetch a new one |
| `WXD_SPARK_ASSET_BUCKET` | optional | `iceberg-bucket` | `iceberg-bucket` | Bucket that receives the job file and the CSV files. |  |
| `WXD_SPARK_ASSET_PREFIX` | optional | `spark_demo` | `spark_demo_alt` | Folder in the bucket. The job goes to app/, the CSV files to raw/. | **Creates** MinIO folders spark_demo/app and spark_demo/raw |
| `WXD_SPARK_APPLICATION` | optional | `s3a://iceberg-bucket/spark_demo/app/load_medallion_demo.py` | `s3a://iceberg-bucket/spark_demo_alt/app/load_medallion_demo.py` | The s3a path of the job file. Derived from bucket and prefix. |  |
| `WXD_SPARK_INPUT_BASE` | optional | `s3a://iceberg-bucket/spark_demo/raw` | `s3a://iceberg-bucket/spark_demo_alt/raw` | The s3a path of the CSV files the job reads. |  |
| `WXD_SPARK_CREATE_VIEWS` | optional | `true` | `true` | Build the gold views after the Spark job finishes. **On:** The views are created. **Off:** Only the job runs. |  |
| `WXD_SPARK_DRIVER_CORES` | optional | `1` | `2` | Driver cores of the submitted job (also read by the Confluent gold submit and the Airflow DAG). |  |
| `WXD_SPARK_DRIVER_MEMORY` | optional | `2G` | `4G` | Driver memory. |  |
| `WXD_SPARK_EXECUTOR_CORES` | optional | `1` | `2` | Executor cores. |  |
| `WXD_SPARK_EXECUTOR_MEMORY` | optional | `2G` | `4G` | Executor memory. |  |
| `WXD_SPARK_INGEST_BATCH_ID` | optional | `spark_demo_batch` | `spark_demo_batch_2` | Batch id the Spark job uses. |  |
| `WXD_SPARK_POLL_INTERVAL` | optional | `15` | `30` | Seconds between status checks of the Confluent gold submit. |  |
| `WXD_SPARK_POLL_TIMEOUT` | optional | `1800` | `3600` | Seconds after which the Confluent gold submit stops waiting. |  |
| `WXD_SPARK_WAIT_TIMEOUT_SEC` | optional | `900` | `1800` | Seconds the Airflow Spark DAG waits for the job. |  |
| `WXD_SPARK_APPLICATION_ID` | optional | none | `<application-id>` | Application id for scripts/03c_spark_application_status.py when you do not pass it on the command line. |  |

#### MinIO and ingestion

MinIO inside CPD holds the CSV files, the Spark job and the Iceberg data. It has no external route by default, so a workstation reaches it through an `oc port-forward` or the route created for the Confluent path.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_OBJECT_STORE_ENDPOINT` | optional | `http://127.0.0.1:19000` | `https://ibm-lh-minio-route-cpd-instance.apps.cluster.example.com` | Trap: this one value serves two jobs. The Spark upload (03a) and MinIO cleanup use the local port-forward http://127.0.0.1:19000. The Confluent path needs the HTTPS MinIO route, and `bin/demo streaming` rewrites this line in .env when it creates the route. After that the upload script points at the route. The comment at the bottom of .env.example still says a plain http route and insecureEdgeTerminationPolicy=Allow: that is out of date, the script creates an HTTPS-only route. Inside the Airflow containers compose overrides it to host.example.com:19000. | **Also needs** oc port-forward svc/ibm-lh-lakehouse-minio-svc 19000:9000 for the Spark path; the MinIO route for the Confluent path |
| `WXD_OBJECT_STORE_INTERNAL_ENDPOINT` | optional | `http://ibm-lh-lakehouse-minio-svc.cpd-instance.svc.cluster.local:9000` | `http://ibm-lh-lakehouse-minio-svc.cpd-instance.svc.cluster.local:9000` | The in-cluster MinIO address. Only reachable from inside the cluster. The Confluent gold submit prefers it. |  |
| `WXD_OBJECT_STORE_ACCESS_KEY` | optional | none | `<minio-access-key>` | MinIO access key. Read from the OpenShift secret by the upload script, or set it yourself. The Confluent compose files need it and have no default. | **Also needs** oc, to read it automatically |
| `WXD_OBJECT_STORE_SECRET_KEY` | optional | none | `<minio-secret-key>` | MinIO secret key. Same source as the access key. Treat it as a secret. |  |
| `WXD_OBJECT_STORE_REGION` | optional | `us-east-1` | `us-east-1` | S3 region name for the MinIO client. |  |
| `WXD_OBJECT_STORE_SSL_VERIFY` | optional | `false` | `true` | Verify the TLS certificate of the object store. **On:** The client checks the certificate (needs a trusted CA). **Off:** The check is skipped, which is what the self-signed port-forward and route need in a lab. |  |
| `WXD_OBJECT_STORE_AUTO_PORT_FORWARD` | optional | `true` | `true` | Let the upload script open the `oc port-forward` to MinIO itself. **On:** The script starts and stops the port-forward. Compose forces it to false inside Airflow containers. **Off:** You start the port-forward yourself. | **Also needs** oc, logged in |
| `WXD_OBJECT_STORE_SERVICE` | optional | `ibm-lh-lakehouse-minio-svc` | `ibm-lh-lakehouse-minio-svc` | The MinIO Kubernetes service name used for the port-forward. |  |
| `WXD_OBJECT_STORE_SERVICE_PORT` | optional | `9000` | `9000` | The MinIO service port. |  |
| `WXD_OBJECT_STORE_SECRET_NAME` | optional | `ibm-lh-minio-secret` | `ibm-lh-minio-secret` | Name of the OpenShift secret that holds the MinIO keys. |  |
| `WXD_OBJECT_STORE_ACCESS_KEY_NAME` | optional | `LH_S3_ACCESS_KEY` | `LH_S3_ACCESS_KEY` | Key name of the access key inside that secret. |  |
| `WXD_OBJECT_STORE_SECRET_KEY_NAME` | optional | `LH_S3_SECRET_KEY` | `LH_S3_SECRET_KEY` | Key name of the secret key inside that secret. |  |
| `WXD_ROUTER_CA_FILE` | optional | none | `certs/router-ca.pem` | PEM file of the OpenShift ingress CA. The truststore build uses it when `oc` is not available. |  |
| `WXD_CPDCTL_PROFILE` | optional | `wxd-demo` | `wxd-demo-dbt` | Name of the cpdctl profile in ~/.cpdctl.config.json. That file is shared by every checkout on the machine, so two demos must use different names. |  |
| `WXD_CPDCTL_USER` | optional | `wxd-demo_user` | `wxd-demo-dbt_user` | cpdctl user entry; the default is the profile name plus _user. |  |
| `WXD_INGEST_BATCH_ID` | optional | none | `<batch-id>` | Batch id for `bin/demo ingest --status` when you do not pass --batch. |  |
| `WXD_INGEST_STORAGE_NAME` | optional | none | `<storage-name>` | Name of the watsonx.data storage the cpdctl ingestion reads from. |  |

#### PostgreSQL reporting

An optional Postgres database that mirrors the dbt gold tables for reporting. `scripts/10b_provision_pg_reporting.sh` creates it and writes these lines back into `.env`. From a workstation open `oc port-forward` and set PG_HOST=localhost and PG_PORT=15432. Keep PG_SSL_MODE=require even over the tunnel.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `PG_HOST` | optional | `ibmas-reporting-primary.cpd-instance.svc.cluster.local` | `localhost` | Read-write service of the Crunchy cluster (named <cluster>-primary). Written by 10b. The query script falls back to a different host when it is empty, so set it. |  |
| `PG_PORT` | optional | `5432` | `15432` | Postgres port. Use the local port of your port-forward from a workstation. |  |
| `PG_DATABASE` | optional | `ibmas_reporting` | `ibmas_reporting` | The reporting database. The query script falls back to the name postgres when it is empty. |  |
| `PG_USER` | optional | `ibmas_reporting_user` | `ibmas_reporting_user` | The reporting user. The query script falls back to a different user when it is empty. |  |
| `PG_PASSWORD` | optional | *your value* | `<provisioned-password>` | Generated by 10b and also stored in the OpenShift secret ibmas-reporting-creds. |  |
| `PG_SSL_MODE` | optional | `require` | `require` | Must stay require. The Crunchy operator only allows hostssl connections, so disable fails with "no pg_hba.conf entry". |  |
| `PG_GOLD_SCHEMA` | optional | `dbt_demo_gold` | `dbt_demo_gold` | Source gold schema that is mirrored. Should match WXD_GOLD_SCHEMA. |  |
| `PG_REPORTING_SCHEMA` | optional | `ibmas_reporting` | `ibmas_reporting` | Target schema inside the database. | **Creates** schema ibmas_reporting with gold_reporting_* tables (by 10c init) |

#### Confluent, Kafka and Flink

The streaming path reads the same four retail CSV files as Kafka topics, builds silver with Flink and writes Iceberg tables. All services reuse the WXD_* values above. Only the schema names and the gold engine are new.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `CONFLUENT_SILVER_SCHEMA` | optional | `confluent_demo_silver` | `confluent_demo_silver_alt` | Iceberg schema for the Flink silver tables. Also the warehouse path of the Iceberg REST container. A change needs the containers recreated and the Flink jobs resubmitted. | **Creates** schema confluent_demo_silver; tables confluent_silver_* |
| `CONFLUENT_GOLD_SCHEMA` | optional | `confluent_demo_gold` | `confluent_demo_gold_alt` | Iceberg schema for the Confluent gold marts. | **Creates** schema confluent_demo_gold; marts confluent_gold_daily_sales, confluent_gold_category_performance, confluent_gold_customer_360 |
| `CONFLUENT_GOLD_ENGINE` | optional | `spark` | `datastage` | Which engine builds the Confluent gold marts: spark (a watsonx.data Spark job) or datastage (a DataStage flow). Both read the same silver tables and write the same gold schema. The flag `--engine` of `bin/demo streaming --gold` overrides it. | **Also needs** spark: WXD_SPARK_DRY_RUN=false; datastage: WXD_DATASTAGE_PROJECT_ID |
| `SCHEMA_REGISTRY_URL` | optional | `http://localhost:28081` | `http://confluent-schema-registry:8081` | Schema Registry address. Scripts on your host use the published port 28081. A service inside the compose network must use http://confluent-schema-registry:8081. |  |
| `ICEBERG_REST_URL` | optional | `http://confluent-iceberg-rest:8181` | `http://localhost:28181` | Iceberg REST catalog used to find the table metadata before registration. Commented out by default; change it only when you run prep_iceberg_schemas.py outside Docker. |  |
| `KAFKA_BOOTSTRAP_SERVERS` | optional | `localhost:29092` | `localhost:29092` | Kafka address for the host-side producer and tools. |  |
| `CONFLUENT_KAFKA_BOOTSTRAP` | optional | `localhost:29092` | `localhost:29092` | Kafka address used by start.sh for its own checks. |  |
| `CONFLUENT_GOLD_S3_BRIDGE` | optional | `0` | `1` | Legacy fallback for the s3 to s3a rewrite in the gold submit. Leave it at 0. |  |

#### DataStage

DataStage is either the alternative gold engine of the Confluent path or a separate medallion path built from scripts/datastage.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_DATASTAGE_PROJECT_ID` | optional | *your value* | `<project-guid>` | The GUID of the CPD project that holds the DataStage flows. The Confluent datastage engine stops without it. The v2 medallion script can look the project up by name instead. | **Also needs** IBM DataStage in the project |
| `WXD_DATASTAGE_PROJECT_NAME` | optional | `ibmas-dlh-medallion-project` | `my-datastage-project` | The readable name of that project (a label only). `.env.example` ships it equal to WXD_CPD_PROJECT. Some older scripts (the Confluent DataStage script and `00a_prepare_watsonx_env.py`) still fall back to `ibmas-ingest-demo` when the value is empty, so keep it set. |  |
| `WXD_DATASTAGE_CONNECTION_NAME` | optional | `watsonx.data Presto connection` | `my-presto-connection` | Name of the Presto connection the flows use. |  |
| `WXD_DATASTAGE_CONNECTION_REF` | optional | none | `<connection-guid>` | GUID of that connection. A placeholder is used when it is empty. |  |
| `WXD_DATASTAGE_CONNECTION_ID` | optional | none | `<connection-guid>` | Connection id override for the v2 flows. |  |

#### Airflow

Airflow reads the same `.env`. Host-side dbt and the DAGs use different object-store settings on purpose (see MinIO and ingestion). The login is fixed in the compose file and is a lab default, not a setting.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_DBT_DAG_MAX_ACTIVE_TASKS` | optional | `3` | `2` | How many dbt tasks of the DAG run at once. |  |
| `WXD_PRESTO_REQUEST_TIMEOUT_SEC` | optional | `60` | `120` | Timeout in seconds of Presto calls made by the DAG helpers. |  |
| `WXD_PROJECT_DIR` | optional | `/opt/airflow/project` | `/opt/airflow/project` | Where the repository is mounted inside the Airflow containers. Set by compose. |  |

#### Metabase

Metabase reuses the WXD_* Presto values. The first-run provisioner creates the admin login and the data source.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `MB_SETUP_EMAIL` | optional | `admin@admin.com` | `admin@admin.com` | The Metabase admin login created on the first run. This is the lab default. |  |
| `MB_SETUP_PASSWORD` | optional | `admin12345` | `admin12345` | The Metabase admin password. Metabase rejects trivially common passwords, so admin/admin (used by Airflow) is not accepted. Lab default; change it for anything shared. |  |
| `MB_SITE_NAME` | optional | `watsonx.data medallion demo` | `my demo` | Site name shown in Metabase. |  |
| `MB_DB_NAME` | optional | `"watsonx.data (Presto)"` | `Presto` | Name of the Presto data source inside Metabase. |  |
| `WXD_METABASE_SCHEMA` | optional | none | `dbt_demo_gold` | Pin Metabase to one schema. Unset shows every schema in the catalog. |  |
| `MB_DB_ADD_ATTEMPTS` | optional | `20` | `40` | How often the provisioner tries to add the data source. |  |
| `MB_DB_ADD_DEADLINE` | optional | `300` | `600` | Seconds after which the provisioner gives up. |  |
| `MB_DB_ADD_INTERVAL` | optional | `15` | `30` | Seconds between attempts. |  |

#### Marquez and OpenLineage

There are two separate Marquez servers. The local one (Docker, port 5010) receives the dbt lineage from your laptop. The one inside the cluster (Helm) receives the Spark lineage. Never put one URL in the other setting.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `OPENLINEAGE_URL` | optional | `http://localhost:5010` | `http://localhost:5010` | The local Marquez API that the dbt wrapper posts to after seed, run, test, build and snapshot. Comment the line out to turn lineage off. If Marquez is not reachable you get a warning and the dbt exit code is kept. | **Also needs** a running local Marquez (bin/demo docker start lineage) |
| `OPENLINEAGE_NAMESPACE` | optional | `dbt_demo` | `dbt_demo_alt` | The Marquez namespace shown for the dbt jobs. |  |
| `OPENLINEAGE_SPARK_URL` | optional | `http://marquez.cpd-instance.svc.cluster.local:5000` | `http://marquez.cpd-instance.svc.cluster.local:5000` | The in-cluster Marquez that the Spark executors post to. It is injected into every Spark job. It is not reachable from your laptop and is not the local container. | **Also needs** Marquez installed in the cluster with the Helm script in 06-openlineage-marquez |
| `OPENLINEAGE_SPARK_NAMESPACE` | optional | `watsonxdata-spark` | `watsonxdata-spark` | The Marquez namespace for the Spark jobs. |  |
| `OPENLINEAGE_SPARK_ENABLED` | optional | `true` | `true` | Commented out by default. Controls whether the Spark OpenLineage settings are injected into submitted jobs. **On:** The OpenLineage listener and URL are added to every Spark submit. **Off:** Spark jobs run without lineage. |  |
| `OPENLINEAGE_SPARK_JAR_VERSION` | optional | `1.32.0` | `1.32.0` | Version of the openlineage-spark_2.12 Maven package. Commented out by default. |  |

#### OpenMetadata and Databand

OpenMetadata reads dbt artifacts. Databand is an optional run tracker for dbt (not for Airflow).

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_DBT_ARTIFACT_DIR` | optional | `07-openmetadata/openmetadata/dbt-artifacts` | `07-openmetadata/openmetadata/dbt-artifacts` | Local folder where the dbt artifacts (manifest, catalog, run results) are staged. |  |
| `WXD_DBT_ARTIFACT_BUCKET` | optional | `iceberg-bucket` | `iceberg-bucket` | Bucket that receives the artifacts for OpenMetadata. |  |
| `WXD_DBT_ARTIFACT_PREFIX` | optional | `openmetadata/dbt-artifacts/dbt_demo` | `openmetadata/dbt-artifacts/dbt_demo_alt` | Folder in that bucket. |  |
| `OM_FERNET_KEY` | optional | none | `<generated-key>` | Encryption key of OpenMetadata. `bin/demo` generates it into .env on the first catalog start. It refuses to start if the database folder is not empty and the key is missing, so keep it. |  |
| `WXD_OM_SKIP_LIVE` | optional | `0` | `1` | Set to 1 to skip the live Presto ingestion and seed OpenMetadata from the staged dbt artifacts only. |  |
| `WXD_OM_SERVICE` | optional | `watsonxdata-presto` | `watsonxdata-presto` | Name of the database service in OpenMetadata. |  |
| `DBND__CORE__DATABAND_URL` | optional | *your value* | `https://<your-tenant>.databand.ai` | Databand tenant URL. Unset means the dbt wrapper does nothing for Databand. Commented out by default. |  |
| `DBND__CORE__DATABAND_ACCESS_TOKEN` | optional | *your value* | `<databand-access-token>` | Databand access token. Needed together with the URL. | **Also needs** an IBM Databand tenant |

#### Governance and reporting

Settings of the IBM Knowledge Catalog and CPD project parts.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_CPD_PROJECT` | optional | `ibmas-dlh-medallion-project` | `ibmas-dlh-medallion-project-alt` | Name of the CPD project that owns the demo connections and assets. It is looked up by name. `bin/demo ikc setup` and scripts/10b_provision_pg_reporting.sh create it when it is missing (10b accepts --no-create-project to stop that). Objects that still carry the older name `ibmas-ingest-demo` are renamed in place by `bin/demo ikc setup`. Two demos on the same CPD must not share it. | **Creates** the CPD project, when it does not exist (by `bin/demo ikc setup` or 10b) |
| `WXD_CPD_CATALOG` | optional | `ibmas-dlh-medallion-catalog` | `my-demo-catalog` | Name of the catalog for the demo. It is listed in `.env.example`; the committed scripts do not read it yet (not verified). |  |
| `WXD_CPD_CONNECTION` | optional | `ibmas-watsonx-data-presto-con` | `my-presto-connection` | Name of the Presto connection that `bin/demo ikc setup` creates in the project and in the Platform assets catalog. The DataStage v2 flows script also reads it. An existing connection is adopted by name, not recreated. | **Needs** `WXD_CPD_PROJECT`<br>**Creates** the Presto connection, when it does not exist |
| `WXD_CPD_DSD` | optional | `ibmas-watsonx-data-presto-dsd` | `my-presto-dsd` | Name of the data source definition (DSD) for the Presto connection, in the Platform assets catalog. A DSD tells IBM Knowledge Catalog which data source the connection belongs to. | **Needs** `WXD_CPD_CONNECTION`<br>**Creates** the data source definition, when it does not exist |
| `WXD_CPD_MDI` | optional | `ibmas-dlh-medallion-mdi` | `my-medallion-mdi` | Name of the metadata import (MDI) of the gold schema. The schemas come from WXD_CPD_MDI_SCHEMAS, else WXD_GOLD_SCHEMA. | **Needs** `WXD_CPD_DSD`<br>**Creates** the metadata import job, when it does not exist |
| `WXD_CPD_MDE` | optional | `ibmas-dlh-medallion-mde` | `my-medallion-mde` | Name of the metadata enrichment (MDE) that profiles the imported tables and checks quality and relationships. | **Needs** `WXD_CPD_MDI`<br>**Creates** the metadata enrichment job, when it does not exist |
| `WXD_CPD_MDI_SCHEMAS` | optional | none | `dbt_demo_gold,dbt_demo_silver` | Optional comma-separated schemas for the metadata import. Without it the dbt gold schema (WXD_GOLD_SCHEMA) is used. |  |
| `WXD_CPD_PG_CONNECTION` | optional | `ibmas-reporting-postgres-con` | `my-reporting-postgres-con` | Name of the reporting Postgres connection that scripts/10b_provision_pg_reporting.sh registers in the CPD project (it can also register it in the Platform assets catalog with --platform-connection). Listed in `.env.example`; the script uses this default name itself. | **Needs** `RUN_PG_REPORTING` |
| `WXD_CPD_PG_DSD` | optional | `ibmas-reporting-postgres-dsd` | `my-reporting-postgres-dsd` | Name of the data source definition for the reporting Postgres. 10b creates it only when you pass --dsd. | **Needs** `WXD_CPD_PG_CONNECTION` |

### What switching a part on pulls in

A short list of the switches that need something, create something by themselves, or cannot be combined with another one. The configurator above does the same for you.

| Switch | Needs | Creates for you | Not together with |
|---|---|---|---|
| `bin/demo docker start metabase` | `WXD_API_KEY`, `MB_SETUP_PASSWORD`, Docker with Compose v2, dbt Gold tables already built | volume metabase-postgres-data; Metabase admin login and Presto data source | - |
| `bin/demo docker start airflow` | `WXD_API_KEY`, Docker with Compose v2, bin/demo docker build once (builds the Airflow image) | volumes airflow-postgres-data, airflow-logs, airflow-plugins; DAGs dbt_medallion_hourly and spark_medallion_hourly (paused) | - |
| `bin/demo docker start lineage` | `OPENLINEAGE_URL`, Docker with Compose v2 | volume marquez-db-data; namespace dbt_demo in Marquez after the first dbt run | - |
| `bin/demo docker start catalog` | Docker with Compose v2, dbt artifacts from scripts/07a_prepare_openmetadata_dbt_artifacts.py for the dbt lineage pass | OM_FERNET_KEY in .env; bind folder 07-openmetadata/openmetadata/docker-volume/db-data; volumes es-data and ingestion-volume-* | - |
| `bin/demo streaming` | `WXD_OBJECT_STORE_ENDPOINT`, `WXD_OBJECT_STORE_ACCESS_KEY`, `WXD_OBJECT_STORE_SECRET_KEY`, Docker with Compose v2 and about 6 GB of free memory (not measured: the Flink task manager alone is set to 3 GB), an oc session to create the MinIO route, internet access for the first Flink image build | 8 Kafka topics (raw_customers, raw_products, raw_orders, raw_order_items and four silver_*); volume confluent-kafka-data; network confluent-network; OpenShift route ibm-lh-minio-route; certs/truststore.jks | - |
| `docker compose --profile watsonxdata up -d` | `PART_STREAMING` | schema confluent_demo_silver; tables confluent_silver_* in watsonx.data | - |
| `bin/demo streaming --silver` | `PART_STREAMING`, `FLAG_PROFILE_WATSONXDATA`, `CONFLUENT_SILVER_SCHEMA` | schema confluent_demo_silver | - |
| `bin/demo streaming --gold` | `PART_STREAMING_SILVER`, `CONFLUENT_GOLD_SCHEMA`, with the spark engine: a registered Spark engine and WXD_SPARK_DRY_RUN=false, otherwise the step only prints its payload | schema confluent_demo_gold; marts confluent_gold_* | - |
| `bin/demo streaming --gold --engine datastage` | `PART_STREAMING_GOLD`, `WXD_DATASTAGE_PROJECT_ID`, IBM DataStage in the CPD project, the script create_datastage_flow.py is a dry run by default (not verified end to end: start.sh passes no --apply) | - | - |
| `bin/demo spark` | `WXD_SPARK_ENGINE_ID`, `WXD_SPARK_BEARER_TOKEN`, `WXD_OBJECT_STORE_ENDPOINT`, oc and a port-forward to MinIO (started by the script when WXD_OBJECT_STORE_AUTO_PORT_FORWARD=true), a registered Spark engine in watsonx.data | schemas spark_demo_bronze, spark_demo_silver, spark_demo_gold; MinIO folders iceberg-bucket/spark_demo/app and iceberg-bucket/spark_demo/raw | - |
| `bin/demo ingest --wait` | `WXD_INGEST_SCHEMA`, cpdctl on the PATH, the CSV files already in MinIO: run bin/demo spark or scripts/03a_upload_spark_assets.py first (bin/demo ingest does not upload) | schema spark_demo_cpdctl_raw; cpdctl profile wxd-demo in ~/.cpdctl.config.json | - |
| `python scripts/datastage/create_medallion_flows_v2.py --create --run` | `WXD_API_KEY`, IBM DataStage in the CPD project, dbt_demo_raw loaded first (bin/demo dbt seed) | schemas datastage_demo_bronze_v2, datastage_demo_silver_v2, datastage_demo_gold_v2 (fixed in the script); DataStage flows | - |
| `bin/demo governance` | `WXD_CPD_HOST`, `WXD_API_KEY`, IBM Knowledge Catalog (watsonx.data intelligence) on the cluster | glossary categories, classifications, business terms, data classes, reference data and rules in IKC | - |
| `bash scripts/10b_provision_pg_reporting.sh` | `WXD_CPD_PROJECT`, `PG_REPORTING_SCHEMA`, the Crunchy Postgres operator on the cluster, oc | Crunchy PostgresCluster ibmas-reporting; Secret ibmas-reporting-creds; database and schema ibmas_reporting; the CPD project WXD_CPD_PROJECT when it does not exist | - |
| `WXD_OBJECT_STORE_AUTO_PORT_FORWARD` | oc, logged in | - | - |


**Product documentation:** [IBM watsonx.data](https://www.ibm.com/docs/en/watsonxdata), [Presto](https://prestodb.github.io/docs/current/), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://docs.confluent.io/platform/current/overview.html), [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [Kafbat UI](https://github.com/kafbat/kafka-ui), [IBM DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [Apache Airflow](https://airflow.apache.org/docs/), [Metabase](https://www.metabase.com/docs/latest/), [OpenLineage](https://openlineage.io/docs/), [Marquez](https://marquezproject.github.io/marquez/), [OpenMetadata](https://docs.open-metadata.org/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [PostgreSQL](https://www.postgresql.org/docs/).
<!-- options:end -->

## After you change a setting

Most settings are read every time a command starts, so the next `bin/demo` call already uses the new value. Three cases need more.

| What you changed | What to do |
|---|---|
| Any `WXD_*` Presto value, the API key or the instance id | Run `bin/demo setup`. It compares the `.env` values before and after. When Presto values changed it recreates the running Airflow containers, and it always runs the Metabase provisioner again when Metabase runs. |
| `WXD_OBJECT_STORE_*` or `CONFLUENT_SILVER_SCHEMA` | `bin/demo setup` recreates the running Iceberg REST and Flink containers. The Flink jobs are gone then, so submit them again with `bin/demo streaming --silver`. |
| Schema names (`WXD_SCHEMA`, `WXD_GOLD_SCHEMA` ...) after the schemas exist | The new names are used from the next run, but the old schemas stay. `WXD_SCHEMA_LOCATION_BASE` only counts when a schema is first created. To move or rebuild, use `bin/demo reset --schemas --dry-run` first, then run it again with `-y`. |
| Metabase, Airflow, Marquez or OpenMetadata values in a container that is already running | Stop and start that part: `bin/demo docker stop airflow`, then `bin/demo docker start airflow`. |

The bearer token lives about 12 hours. If a Spark call returns HTTP 401, run `bin/demo setup` again or `python3 scripts/00b_get_token.py --export`.

### Pitfalls

These are the settings that most often cause a silent surprise.

* **`WXD_SPARK_DRY_RUN=true` is the shipped default.** `bin/demo spark` then prints the job payload and exits. Nothing is submitted and no Spark table appears. The Spark gold step of `bin/demo streaming --gold` follows the same variable. Set it to `false` in `.env` when you want a real run.
* **`WXD_OBJECT_STORE_ENDPOINT` serves two jobs.** The Spark upload uses a local `oc port-forward` (`http://127.0.0.1:19000`). The Kafka and Flink path needs the HTTPS MinIO route, and `bin/demo streaming` rewrites this one line in `.env` when it creates the route. After that, the upload script points at the route too. Re-check the value when you switch between the paths. Inside the Airflow containers compose sets its own value.
* **`WXD_GOLD_MATERIALIZED` changes nothing for the three gold models.** Each model pins its own materialization: `gold_daily_sales` is a table, the other two are views.
* **Rotating the API key.** Every `bin/demo setup` fetches or renews `WXD_API_KEY`. A new key invalidates the old one for every holder of that CPD user.
* **Two Marquez servers.** `OPENLINEAGE_URL` is the local container for dbt. `OPENLINEAGE_SPARK_URL` is the one inside the cluster for Spark. They are not interchangeable.
* **Some fallbacks in the code do not match `.env.example`.** The Postgres query script and the Spark submit use different fallback values when a line is empty. Keep the lines filled.

## Two demos on one cluster

You can run this demo next to its sibling, the manufacturing demo, on the same cluster. The data names are different by design. What is shared is state outside the repositories, and these names must differ between the two `.env` files:

| What | Setting | Why |
|---|---|---|
| cpdctl profile and user | `WXD_CPDCTL_PROFILE`, `WXD_CPDCTL_USER` | Both demos default to `wxd-demo`, and `~/.cpdctl.config.json` is shared. The last run wins. |
| CPD project | `WXD_CPD_PROJECT` (and every other CPD object name you set) | The same name would adopt the other demo's objects. |
| Schema prefixes and MinIO folders | `WXD_SCHEMA`, `WXD_SPARK_SCHEMA`, `WXD_SPARK_ASSET_PREFIX`, `CONFLUENT_*_SCHEMA` | Keep them disjoint. Both demos can share the catalog and the bucket. |
| CPD user and API key | `WXD_CPD_USERNAME`, `WXD_USER` | A new key for the same user breaks the other demo. Use a separate user, or do not run `bin/demo setup` in one demo while the other runs. |
| Marquez route in OpenShift | route host names `marquez-api` and `marquez-web` | Install the cluster Marquez for only one demo, or change the hosts. |
| Reporting Postgres | `PG_HOST`, `PG_DATABASE`, `PG_REPORTING_SCHEMA` | Same names on different servers are fine. On one server, change them. |

Details and the full check list are on [Running both demos](parallel-demos.md). The sibling site is at <https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/>.

Next: [Check that it works](verify.md), or [Troubleshooting](troubleshooting.md) if a step failed.

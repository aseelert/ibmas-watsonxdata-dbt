# Scripts and automation

**Reference.** `bin/demo` is the one command you use; behind it sit many small scripts. This page lists what each one does, and whether it only reads or also changes things. Use it when you want to know what a command will do before you run it. The values the scripts read are in the [full .env example](../configure.md#full-env-example).

The repository is a runnable demo, not just a slide deck. This page explains
the scripts in execution order and distinguishes safe validation commands from
operations that create or remove resources. It is organized by directory
because the demo itself is organized that way: `01-dbt/`, `02-metabase/`,
`03-spark/`, `04-confluent-streaming/`, `05-airflow/`, `06-openlineage-marquez/`,
`07-openmetadata/`, `08-governance/`, and `09-agent-tools/` each hold one
workshop path, plus a root `scripts/` folder of setup and operations helpers
that every path shares.

--8<-- "docs/snippets/scripts-map.html"

!!! warning "Verify with IBM"
    This page documents the workshop's own automation, not an IBM-supported
    product CLI. None of the naming, flag conventions, or script boundaries
    below should be read as an IBM product interface — verify anything you
    plan to reuse against a supported [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) or Cloud Pak for Data
    release.

## The supported entry point

Use `bin/demo` for the normal workshop route. It keeps the demo commands short
and shields attendees from folder details until they need to inspect them.

| Command | What it does | Changes data or services? |
| --- | --- | --- |
| `bin/demo doctor` | Read-only check of `.env`, connection JSON, CA cert, token expiry and Docker, with the exact fix for each problem | No; read-only. Run it when something fails or before an agent starts work |
| `bin/demo governance` | Provisions the IKC governance model (categories, classifications, business terms, data classes, rules) in CPD, one artifact at a time in dependency order. Wraps `scripts/06b_provision_ikc_governance.py`; use `--verify-only` or `--dry-run` first | Yes; creates and publishes artifacts in IKC |
| `bin/demo ikc [setup\|verify]` | Creates or adopts the CPD project, the Presto connection, the data source definition, a metadata import of the Gold schema and a metadata enrichment, by name and idempotently. Wraps `scripts/06c_provision_cpd_fabric.py` (run with `.venv/bin/python`); `--dry-run` shows the plan, `--run` re-runs the import and enrichment jobs, `--schemas` sets the imported schemas. See [Catalog and governance](catalog-governance.md#project-connection-import-and-enrichment-bin-demo-ikc) | `setup`: yes, creates objects in Software Hub and refreshes the connection's API key. `verify`: no, read-only |
| `bin/demo setup` | Refreshes `.env`: CPD login, API key, bearer token, derived endpoints/certs | Yes; writes local configuration and may use `oc`. **Run this first, every session** — the bearer token and login are short-lived, so `setup` is designed to be safe and cheap to re-run before anything else |
| `bin/demo dbt build` | Runs the [dbt](https://docs.getdbt.com/) reference transformation and tests | Yes; creates/updates [Iceberg](https://iceberg.apache.org/docs/latest/) relations |
| `bin/demo spark` | Uploads assets, then submits the [Spark](https://spark.apache.org/docs/latest/) medallion job, waits for `FINISHED`, and builds the two Gold [Presto](https://prestodb.github.io/docs/current/) views | Yes, **if** `WXD_SPARK_DRY_RUN=false` in `.env` (the checked-in `.env.example` defaults it to `true`, i.e. preview-only, until you flip it). Pass `--dry-run` or `--validate-config` on the command to force a preview regardless of `.env` |
| `bin/demo ingest` | Runs the [cpdctl](https://github.com/IBM/cpdctl) native-ingestion path (raw only, no bronze/silver/gold) | Yes; writes raw Iceberg tables. Pass `--wait` to block until the batch finishes |
| `bin/demo streaming` | [Confluent](https://docs.confluent.io/platform/current/overview.html) (Kafka/Flink/Iceberg) stack. No args = full bring-up (`--all`); pass `--silver` / `--gold` / `--status` / `--reset` / `--stop` to target one stage | Depends on the stage — see [Confluent streaming](#confluent-streaming) below |
| `bin/demo query` | Reads the dbt Gold marts | No; read-only queries |
| `bin/demo validate` | Compares available Gold outputs across dbt/Spark/Confluent; skips (does not fail) any path that hasn't been built yet | No; read-only queries |
| `bin/demo reset --dry-run` | Shows what a reset would remove | No |
| `bin/demo metabase` | Legacy alias of `bin/demo docker start metabase` | Yes; starts containers |
| `bin/demo airflow` | Legacy alias of `bin/demo docker start airflow` | Yes; starts containers |
| `bin/demo lineage` | Legacy alias of `bin/demo docker start lineage` | Yes; starts containers |
| `bin/demo catalog` | Starts [OpenMetadata](https://docs.open-metadata.org/) and runs catalog ingestion | Yes; starts containers and writes metadata |

`bin/demo setup`, `spark`, `ingest`, `streaming`, `query`, `validate`, and
`reset` all forward any extra arguments to the underlying script — e.g.
`bin/demo streaming --gold --engine spark` or `bin/demo validate --paths
dbt,spark` — so the raw `scripts/03b_...`, `04-confluent-streaming/...`, or
`scripts/reconcile_gold.py` invocations below are rarely needed directly;
reach for `bin/demo` first.

## What `bin/demo` checks before it runs

Most commands check your settings first, so that a stale file does not cost you minutes. Each check is a warning, not an error: the ones that matter pause for 5 seconds so a person or an agent notices, and then the command carries on. The table says what you see and what happens. Set `WXD_SKIP_PREFLIGHT=1` to silence all of them; the file layout is in the [full .env example](../configure.md#full-env-example).

| Situation | What happens |
|---|---|
| `watsonx_data/instance_details.json` is missing | Stops with the exact place in the user interface to export it from. `.env` is not touched. In a terminal, an empty `.env` starts a guided wizard instead |
| The JSON is there but old (engine host or instance id differ from the live cluster) | Warns, shows both values, pauses 5 s and advises `bin/demo setup --overwrite`. With `--overwrite` the live cluster values replace the old JSON values. Needs an `oc` session |
| The JSON is missing but `oc` is logged in | `bin/demo setup` builds the JSON from the cluster (engine route, instance id, CA chain) and says so. Re-export it from the user interface any time to replace it |
| `.env` is missing, empty or copied from `.env.example` | Setup fills in what it can. A placeholder `WXD_OC_PASSWORD` is reported clearly instead of failing inside `oc login` |
| `WXD_CPD_PASSWORD` is a placeholder or differs from the cluster secret | It is read from the cluster, and a changed value is flagged |
| The Cloud Pak admin cannot log in (401) | If `oc` is logged in and the secret holds another password, setup retries with it and fixes `.env`. Otherwise it lists the likely causes and pauses |
| `WXD_HOST`, `WXD_INSTANCE_ID` or `WXD_API_KEY` is empty or a placeholder when you run `bin/demo dbt` | Warns with the fix (`bin/demo setup`) and pauses 5 s |
| `certs/watsonxdata-ca.pem` is missing when you run dbt | Warns and pauses 5 s |
| Docker is not running | A hint only; Docker is needed for [Metabase](https://www.metabase.com/docs/latest/), [Marquez](https://marquezproject.github.io/marquez/), [Airflow](https://airflow.apache.org/docs/), OpenMetadata and streaming, not for dbt, Spark or ingestion |
| `bin/demo spark`, `ingest`, `query`, `validate`, `reset`, `streaming`, `governance`, `ikc` | The same `.env`, JSON and certificate checks run first |
| `--dry-run` and the summary at the end of setup | Passwords, tokens and keys are masked |

Running setup against another env file can invalidate the key in your real `.env`; see [Troubleshooting](../troubleshooting.md). The read-only command `bin/demo doctor` runs the same checks without changing anything.

## Environment and authentication

| Script | Purpose | When to use it |
| --- | --- | --- |
| `scripts/00a_prepare_watsonx_env.py` | Builds or refreshes the local `.env`, derives endpoints, manages certificate material, and can use `oc` for discovery. Also warns (non-fatally) about a stale connection JSON and about Docker not running; see [Troubleshooting](../troubleshooting.md) | First setup and when cluster configuration changes |
| `scripts/00b_get_token.py` | Validates/refreshes the API-token path needed by services such as Spark | At the start of a working session or when a token expires |
| `scripts/check_hosts.py` | Read-only check that every required cluster hostname is in `/etc/hosts`, resolves to the expected bastion IP, and is TCP-reachable | Whenever "connection refused" errors are hard to diagnose, or right after a new laptop is set up |
| `scripts/refresh_token.py` | Fetches a fresh CPD bearer token (`WXD_SPARK_BEARER_TOKEN`, ~12-hour lifetime) using the already-stored username and API key, and writes it back to `.env`; `--check` only decodes and prints the current expiry | When a Spark submission starts failing with an auth error, or before a long working session |
| `scripts/01_bootstrap_watsonxdata.py` | Creates the demo schemas required by the lakehouse paths | Before the first full run on a clean environment |
| `scripts/02_dbt_env.sh` | Loads `.env`, selects the repo dbt profile, and calls dbt | Always use through `bin/demo dbt` or directly for advanced dbt commands |

The dbt profile is generated locally from
`01-dbt/profiles/profiles.example.yml`; it contains environment-variable
references rather than credentials. Keep `.env`, certificates, tokens, and
downloaded connection JSON files out of Git.

`check_hosts.py` and `refresh_token.py` read every host, IP, and domain from
environment variables rather than hardcoding this workshop's own cluster, so
they work unmodified against a different environment — see
the [full .env example](../configure.md#full-env-example) for the `.env` contract.

## Reference dbt path

```bash
bin/demo dbt debug
bin/demo dbt seed
bin/demo dbt build
bin/demo validate
```

`dbt build` is the recommended workshop command because it builds models and
runs the associated tests. The source fixtures are under `01-dbt/seeds/`; the
SQL models are organized under `01-dbt/models/bronze`, `silver`, and `gold`.
See [dbt and Presto](dbt.md) for what actually executes when that command
runs.

## Managed Spark path

| Script | Purpose | Default safety behavior |
| --- | --- | --- |
| `scripts/03a_upload_spark_assets.py` | Uploads the Spark application and source fixtures to the configured object-store location | Writes assets when run |
| `scripts/03b_submit_spark_application.py` | Builds and submits the watsonx.data Spark API request | Dry-run by default; set `WXD_SPARK_DRY_RUN=false` to submit |
| `scripts/03c_spark_application_status.py` | Polls or displays the submitted application status | Read-only |

The Python application is [load_medallion_demo.py](https://github.com/aseelert/ibmas-watsonxdata-dbt/blob/main/03-spark/spark/load_medallion_demo.py).
It is not a dbt model rendered in another form: it is a submitted distributed
application that reads assets from [object storage](https://min.io/docs/minio/linux/index.html) and writes Iceberg tables.

## Ingestion, validation, and Iceberg demonstrations

| Script | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `scripts/04_ingest_with_cpdctl.py` (`bin/demo ingest`) | Demonstrates native watsonx.data ingestion through `cpdctl`; this lands data and does not replace downstream transformation — see [Ingest to Bronze](ingestion.md#a-path-that-stops-at-raw-on-purpose-cpdctl-native-ingestion) for the flow diagram | Mutates; writes raw data into Iceberg |
| `scripts/05_query_gold.py` | Runs readable Gold-level verification queries | Read-only |
| `scripts/06_demo_time_travel.py` | Demonstrates Iceberg snapshot/time-travel behavior where the target engine supports the query | Read-only |
| `scripts/create_gold_views.py` | Creates the `gold_category_performance` and `gold_customer_360` marts as Presto **views** for the Spark or Confluent path, using the exact SQL from the dbt models, so all three paths agree on shape (table vs. view) as well as rows. It is idempotent: it `DROP`s whatever already exists at each name (table or view) before creating the view | Mutates; issues `DROP` and `CREATE VIEW` against the shared Iceberg catalog |
| `scripts/reconcile_gold.py` | Compares the Gold results across the dbt, Spark, and Confluent paths by running a symmetric two-directional `EXCEPT` between a reference path and each other path; a non-zero row count on either side is a real discrepancy and the script exits non-zero | Read-only; issues `SELECT`/`EXCEPT` queries only |

`create_gold_views.py` exists because a Spark-created view is a Hive view, and
watsonx.data's Presto engine refuses to read Hive views ("Hive views are not
supported"). Building the view through Presto instead keeps the three paths
byte-for-byte comparable, which is exactly what `reconcile_gold.py` then
proves.

## Governance and catalog automation

| Script | Purpose |
| --- | --- |
| `scripts/06b_provision_ikc_governance.py` | Provisions the sample governance assets when the target IBM capability is available |
| `scripts/06c_provision_cpd_fabric.py` (`bin/demo ikc`) | Creates or adopts the project, Presto connection, data source definition, metadata import and metadata enrichment; renames objects from older names instead of recreating them |
| `scripts/07a_prepare_openmetadata_dbt_artifacts.py` | Prepares dbt artifacts for OpenMetadata ingestion |
| `scripts/07b_generate_lineage_docs.sh` | Generates lineage-related documentation artifacts |
| `scripts/07c_upload_dbt_artifacts.py` | Uploads prepared dbt artifacts to the configured metadata flow |
| `scripts/07d_apply_openmetadata_governance.py` | Applies the sample OpenMetadata governance enrichment |
| `scripts/seed_openmetadata_tables.py` | Offline fallback that seeds OpenMetadata with the medallion table entities (database → schema → table, with columns and types) read straight from the dbt `catalog.json`, so dbt lineage has something to attach to even when Presto is unreachable for a live metadata ingestion | Mutates the OpenMetadata catalog; every write is an idempotent PUT (create-or-update) |
| `scripts/10_configure_ikc_reporting.sh` | Configures optional IKC reporting integration |
| `scripts/10b_provision_pg_reporting.sh` and `10c_pg_reporting.py` | Provision and load the optional [PostgreSQL](https://www.postgresql.org/docs/) reporting example. `10b` also looks up or creates the CPD project (`WXD_CPD_PROJECT`, default `ibmas-dlh-medallion-project`), registers the connection `ibmas-reporting-postgres-con` and, with `--dsd`, the data source definition `ibmas-reporting-postgres-dsd`. With `--skip-cluster --skip-postgres` it runs CPD-only and does not need the Crunchy operator |
| `scripts/datastage/create_medallion_flows_v2.py` | Builds the five DataStage flow files, posts them to the project and with `--run` compiles and runs them in order (`--build`, `--create`, `--run`, `--verify`). The project (`WXD_CPD_PROJECT`) and connection (`WXD_CPD_CONNECTION`) are looked up by name, so a rebuilt cluster needs no edit; `WXD_DATASTAGE_PROJECT_ID` and `WXD_DATASTAGE_CONNECTION_ID` are optional overrides. If they are not found it stops with "run: bin/demo ikc setup". Before each flow runs, its target tables are dropped and recreated through Presto |
| `scripts/report_dbt_to_databand.py` | Optional: reports a completed dbt run's `manifest.json`/`run_results.json` (already sitting in `target/` after a normal `dbt run`) to a Databand tenant, using Databand's Airflow-independent core tracking SDK | Read-only against this repo; sends the run report to an external Databand tenant. Run it right after `scripts/02_dbt_env.sh run`/`test` |

`report_dbt_to_databand.py` exists because the Airflow-level Databand
integration (`dbnd-airflow` and friends) hard-imports Airflow 1.x-only module
paths and is broken on Airflow 2.x/3.x. This dbt-level script uses only
Databand's core package, which has no Airflow dependency, so it works
regardless of which Airflow version the optional [Airflow stack](#airflow)
below is running.

## Reset and cleanup

Cleanup is intentionally explicit because it can remove containers, volumes,
schemas, object-store files, or data created by this demo.

```bash
bin/demo reset --dry-run
scripts/11_reset_demo.sh --all --dry-run
```

| Script | Scope |
| --- | --- |
| `scripts/08_cleanup_watsonxdata.py` | Lakehouse schemas and objects selected by its options |
| `scripts/09_cleanup_minio.py` | Demo object-store assets selected by its options |
| `scripts/11_reset_demo.sh` | Coordinated Docker, warehouse, and/or object-store reset; use `--dry-run` first |

The cleanup scripts are part of the demo story: a workshop must be repeatable
from a known starting state, but a presenter should never run a broad reset
against a shared environment without checking the resolved targets.

## Cluster operations (outside the demo lifecycle)

These two scripts do not build or clean up demo data. They manage the shared
OpenShift cluster the whole demo runs against, so treat them with more caution
than anything above — a mistake here can affect other people's sessions, not
just your own workshop run.

| Script | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `scripts/cpd_maintenance.sh` | Graceful shutdown/restart of the Cloud Pak for Data services on OpenShift that back this demo (watsonx.data, IBM Knowledge Catalog, [DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x)): `status`/`verify` report health, while `restart`/`shutdown`/`startup`/`prepare-upgrade`/`resume-upgrade`/`drain-node`/`uncordon-node` change cluster state | `status` and `verify` are read-only; every other action calls `oc patch`/`oc apply`/node drain commands. Always run `prepare-upgrade --dry-run` first |
| `scripts/reduce_postgres_cpu.sh` | Lowers the CPU request on five EDB PostgreSQL clusters backing IKC/lakehouse services, to free capacity on a constrained cluster | Mutates; logs into OpenShift and runs `oc patch` against each `clusters.postgresql.k8s.enterprisedb.io` resource |

!!! warning "Verify with IBM"
    `cpd_maintenance.sh`'s shutdown/restart sequencing (watsonx.data →
    DataStage → IBM Knowledge Catalog, and the reverse on startup) reflects
    dependencies observed on this specific cluster. Confirm the supported
    shutdown/startup order for your own Cloud Pak for Data topology before
    reusing this pattern.

---

## Metabase

Metabase is the BI layer the dbt, Spark, and Confluent gold marts are queried
from. See [Metabase](metabase.md) for what the dashboard shows; the scripts
below are what get it there without a manual click-through.

| Script | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `02-metabase/metabase/entrypoint.sh` | Container entrypoint that imports the watsonx.data CA certificate into the JVM truststore before Metabase's Presto (Trino) driver starts, so TLS validation to Presto succeeds. Runs automatically as the container's `ENTRYPOINT`; failures here are non-fatal (they log a warning and let Metabase continue) | Mutates only the container's own Java truststore; not run by hand |
| `02-metabase/metabase/provision.py` | Creates the first Metabase admin user, adds the watsonx.data Presto data source, and creates one native-SQL demo chart per medallion path (dbt/Spark/Confluent `gold_daily_sales`) on a shared dashboard | Mutates Metabase's own configuration and content. Fully idempotent — safe to re-run after `scripts/11_reset_demo.sh --docker` |

`provision.py` is what makes OpenMetadata's Metabase-lineage ingestion (see
below) have something real to draw a line back to: without at least one demo
chart querying the real Presto tables, Metabase would only expose its own
bundled sample e-commerce dataset, and the BI-lineage story would be empty.

## Confluent streaming

The Confluent path is Kafka → [Flink](https://nightlies.apache.org/flink/flink-docs-stable/) → Iceberg, with a Spark or DataStage job
building gold. `04-confluent-streaming/confluent/start.sh` is the entry point;
everything else in `04-confluent-streaming/confluent/scripts/` and `confluent/spark/` is invoked by
it or runnable standalone for teaching a single stage in isolation. See
[Streaming](streaming.md) for the conceptual walkthrough.

--8<-- "docs/snippets/scripts-confluent.html"

| Script | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `confluent/start.sh` | Single argument-driven orchestrator for the whole stack: `--all` (default) brings up the virtualenv, builds the Flink image, starts the 7 containers, creates topics, and seeds the 4 CSVs into Kafka; `--stack` starts only the containers; `--silver` runs the Flink silver pipeline; `--gold` builds the gold marts (`--engine spark\|datastage`); `--status` reports health/topic counts read-only; `--reset` tears the stack down (calls `scripts/11_reset_demo.sh --confluent`); `--stop` stops containers without deleting volumes | Depends on the action: `--status` is read-only; `--all`/`--stack`/`--silver`/`--gold`/`--reset`/`--stop` all mutate containers, topics, or Iceberg tables. Supports `--dry-run` and `-y`/`--yes` on every action |
| `04-confluent-streaming/confluent/scripts/create-topics.sh` | Idempotently creates the 8 demo Kafka topics (4 `raw_*` + 4 `silver_*`); the broker has auto topic-creation turned off on purpose | Mutates the Kafka cluster (creates topics if missing) |
| `04-confluent-streaming/confluent/scripts/ingest_csv_to_kafka.py` | Reads the 4 seed CSVs and produces each row to Kafka as Avro, governed by a schema registered in [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html) (one `<topic>-value` subject per topic, from the `.avsc` contracts in `confluent/schemas/`) | Mutates; produces messages to Kafka and registers schemas |
| `04-confluent-streaming/confluent/scripts/expose_minio_route.sh` | One-time setup that creates an OpenShift Route for the watsonx.data MinIO service, registers the matching `/etc/hosts` entry, and writes `WXD_OBJECT_STORE_ENDPOINT` to `.env`, so Docker containers can read/write the real Iceberg bucket without an `oc port-forward` tunnel | Mutates; creates an OpenShift Route and edits local `/etc/hosts` and `.env` |
| `04-confluent-streaming/confluent/scripts/prep_iceberg_schemas.py` | Two phases selected by `--phase`: `schema` creates the Confluent silver and gold Iceberg schemas in watsonx.data via Presto before Flink starts; `register` queries the Iceberg REST catalog for each silver table's current metadata location and calls Presto's `register_table` procedure so the table becomes visible in watsonx.data | Mutates; issues `CREATE SCHEMA` and `CALL … register_table(...)` via Presto |
| `04-confluent-streaming/confluent/scripts/submit-flink.sh` | Renders `.env`-driven placeholders (object-store endpoint, schema registry URL, schema name) into `silver_jobs.sql`, waits for the Flink JobManager and SQL Gateway, cancels any already-running `confluent-silver-*` job, and submits the rendered SQL | Mutates; submits (and can cancel) Flink jobs |
| `04-confluent-streaming/confluent/scripts/submit_confluent_gold.py` | POSTs `confluent/spark/confluent_gold.py` to the watsonx.data Spark engine, using the same REST/auth pattern as `scripts/03b_submit_spark_application.py`; after the app finishes, it calls `scripts/create_gold_views.py` to add the two view marts, unless `--no-views` is passed | Dry-run capable (`--dry-run`); otherwise mutates by submitting a Spark application and creating Presto views |
| `04-confluent-streaming/confluent/scripts/create_datastage_flow.py` | The DataStage alternative gold engine: loads a parameterized flow template (`confluent/datastage/confluent_gold_flow.json`), substitutes `.env`-driven values, and can create/compile/run the flow via the CP4D DataStage REST API | Dry-run by default; `--apply` (and optionally `--run`) mutate the CP4D project by creating/compiling/running a DataStage flow. Requires a live DataStage service — there is no way to validate the POST offline |
| `confluent/spark/confluent_gold.py` | The PySpark job itself: reads the Flink-written `confluent_demo_silver` tables and writes the physical `confluent_gold_daily_sales` table (the two view marts are added afterward, through Presto, by `create_gold_views.py`) | Mutates Iceberg; runs on the watsonx.data Spark engine, not on a workstation |

`04-confluent-streaming/confluent/scripts/submit_confluent_gold.py` and
`confluent/spark/confluent_gold.py` need `create_gold_views.py` for the same
reason `03b_submit_spark_application.py` does not create views itself: a
Spark-created view is a Hive view, and watsonx.data's Presto engine cannot
read Hive views.

## Airflow

The two DAGs under `05-airflow/airflow/dags/` are not scripts you run
directly — they are Airflow DAG definitions that Airflow schedules and
executes when the [Airflow](airflow.md) stack is started with
`bin/demo docker start airflow`.

| DAG file | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `dag_dbt_medallion.py` | DAG `dbt_medallion_hourly`. Orchestrates the dbt/Presto medallion as one Airflow task per table (bootstrap schemas → raw seed → bronze → silver → gold → dbt test → query gold), mirroring the dbt `ref()` graph so dependent models run in true lineage order | Mutates; each task is a real `dbt seed`/`dbt run`/`dbt test` invocation against the shared Iceberg catalog |
| `dag_spark_medallion.py` | DAG `spark_medallion_hourly`. Submits the one Spark application that builds the whole medallion in a single distributed job, then verifies bronze/silver/gold with one Presto task per layer plus a business query on gold | Mutates; submits a Spark application and writes to Iceberg. Verification tasks are read-only queries |

Both DAGs read every connection value from `.env` (via the dbt profile for
the dbt DAG, and via a shared `airflow/dags/common/wxd.py` helper for the
Spark DAG); nothing cluster-specific is hardcoded in the DAG files themselves.

## OpenLineage / Marquez

`scripts/emit_openlineage_events.py` (root `scripts/`, documented here because
it is single-purpose plumbing for this stack) and the OCP installer below
implement the runtime-lineage view described in [Lineage methods](lineage.md).

!!! note "Why [watsonx_presto](https://docs.getdbt.com/docs/core/connect-data-platform/watsonx-presto-setup) needs a runtime patch for [OpenLineage](https://openlineage.io/docs/)"
    The `openlineage-dbt` library's internal `Adapter` enum only covers adapters
    it explicitly supports — `trino`, `bigquery`, `snowflake`, etc. The
    `watsonx_presto` dbt adapter is not in that list, so without intervention
    every `dbt build` would silently skip OpenLineage emission with a
    `NotImplementedError`. The fix is a runtime monkey-patch: the script adds
    `WATSONX_PRESTO` to the `Adapter` enum and rewires `extract_adapter_type`
    and `extract_namespace` to treat it as Trino, producing a `trino://` dataset
    namespace in Marquez — which is correct because watsonx.data Presto is
    API-compatible with Trino. The patch is applied before the `DbtLocalArtifactProcessor`
    is instantiated and is invisible to the rest of the run.

| Script | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `scripts/emit_openlineage_events.py` | Patches the `openlineage-dbt` library at runtime to add `WATSONX_PRESTO` to its `Adapter` enum (mapped to `TRINO`) and emits OpenLineage events for a completed dbt run to Marquez. Called automatically by `scripts/02_dbt_env.sh` after a successful dbt run; no-ops if `OPENLINEAGE_URL` is not set | Mutates the external Marquez instance (posts run events); not normally run standalone |
| `06-openlineage-marquez/openlineage-marquez/ocp/install-marquez-ocp.sh` | Deploys Marquez (the OpenLineage metadata server) onto the shared OpenShift cluster: a dedicated EDB PostgreSQL 16 cluster, the Marquez Helm chart pulled from GitHub, and OpenShift Routes for ingress. `--uninstall` reverses it; `--dry-run` previews every command | Mutates the OpenShift cluster (creates a Postgres cluster, a Helm release, and Routes in `cpd-instance`). This is cluster infrastructure, not workshop data — treat it like the [cluster operations](#cluster-operations-outside-the-demo-lifecycle) scripts above |

## OpenMetadata

OpenMetadata is the catalog/governance demonstration described in
[Catalog and governance](catalog-governance.md). It assumes the medallion
already exists — none of its scripts build data, only metadata about data
that dbt or Spark already built.

| Script | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `07-openmetadata/openmetadata/ingestion/get_om_token.py` | Logs in as the OpenMetadata admin and mints a short-lived (1-hour) JWT for the built-in `ingestion-bot` service account, printing only the token to stdout (all diagnostics go to stderr) so a caller can capture it directly | Mutates OpenMetadata only in the trivial sense of issuing a new token; does not touch catalog content |
| `07-openmetadata/openmetadata/ingestion/run-ingestion.sh` | Drives the full catalog demo in up to six passes: (1) table entities via a live Presto metadata ingestion, falling back to `scripts/seed_openmetadata_tables.py` if Presto is unreachable; (2) BI lineage from Metabase; (3) profiler stats; (4) sample data + PII auto-tagging; (5) dbt lineage/tags from the dbt manifest and catalog; and a final pass tying it together | Mutates the OpenMetadata catalog throughout; passes 2-4 are skipped (non-fatally) when pass 1 fell back to the offline seed |

`scripts/seed_openmetadata_tables.py` (documented under
[Governance and catalog automation](#governance-and-catalog-automation)
above) is the offline fallback pass 1 of `run-ingestion.sh` reaches for.

## Agent tools

`09-agent-tools/mcp-server/watsonx_projects_mcp_server.py` is a standalone
[Model Context Protocol](https://modelcontextprotocol.io/) server, not a
demo-lifecycle script. It exposes tools to list, check, and inspect CPD/
watsonx.ai projects so an AI coding assistant (this repository was built with
one) can validate project state before an operation, instead of guessing.

| Tool | Purpose | Read-only or mutates? |
| --- | --- | --- |
| `list_projects` | Lists CPD/watsonx.ai projects visible to the configured credentials | Read-only |
| `check_project_exists` | Checks whether a named project exists | Read-only |
| `get_project_details` | Returns metadata for one project by name or GUID | Read-only |
| `validate_connection` | Confirms the configured CPD host/credentials can authenticate | Read-only |

Every tool in this server only reads state (it authenticates, then issues
`GET` requests against the CPD `/v2/projects` API); none of them create,
modify, or delete a project. It is the one script on this page you can run
against a shared cluster with no data-safety caveat at all.

---

Related pages: the [full .env example](../configure.md#full-env-example) for the `.env` contract
these scripts read from, [Platform choice](platform-choice.md) for how the
open-source composition documented here compares to the IBM platform option,
and [Lineage methods](lineage.md) for how the OpenLineage/Marquez and
OpenMetadata passes fit together.

## Where to go next

Back: [Services and ports](../reference.md)  
Next: [Image versions](image-versions.md)

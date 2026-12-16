# Troubleshooting

This page is for you when a command of this workshop fails or a console stays empty. Each entry follows one shape: what you see, why it happens, what to do. Search for the error text, or filter by component. Entries marked "not observed" are precautions taken from the code or the notes of the repository, not failures anyone reproduced. Start with `bin/demo doctor`, which checks your settings and says which fix to use, and keep the [full .env example](configure.md#full-env-example) open to compare values. If nothing here matches, go back to [Check that it works](verify.md) to find the first step that fails.

Run this first. It only reads, it never changes anything:

```bash
bin/demo doctor
```

It checks the values in `.env`, the connection JSON, the CA certificate, how long the token still lives, and whether Docker runs. Each problem gets one line with the command that fixes it.

## dbt debug fails with 503 service unavailable { .ts data-component="dbt" }

You see this when the [Presto engine](https://prestodb.github.io/docs/current/) behind your connection file no longer exists, usually after the [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) instance was rebuilt.

**You see:**

```text
503 service unavailable
```

**Cause.** The connection JSON still names the old Presto engine. In the run that found this, the engine had been renamed (for example from `presto-01` to a new name).

**Fix.** Export the Presto connection details again from the watsonx.data user interface, save them as `watsonx_data/instance_details.json`, then run `bin/demo setup --overwrite`. After any cluster or instance rebuild, re-export the JSON first.

## 401 unable to find instance with given instance id { .ts data-component="dbt" }

The instance id is part of every request. When it changes, the old value is rejected.

**You see:**

```text
401 ... unable to find instance with given instance id
```

**Cause.** The watsonx.data instance id changed together with the engine, and `.env` still holds the old one.

**Fix.** Same as above: re-export the JSON (it carries the new `instance_id`) and run `bin/demo setup --overwrite`. `bin/demo setup` and `bin/demo doctor` now compare the JSON with `.env` and warn when they differ.

## bin/demo setup puts the old host and instance id back into .env { .ts data-component="general" }

You edit `.env` by hand, run setup, and your values are gone.

**You see:** the old host and instance id in `.env` after a successful `bin/demo setup`, with no error.

**Cause.** `bin/demo setup` trusts `watsonx_data/instance_details.json`. If that file is stale, it writes the stale values back.

**Fix.** Fix the JSON (re-export it), never `.env` by hand. With `--overwrite`, the live cluster values replace stale JSON values, and an `oc` session is needed for that.

## Password login failed (401) while fetching tokens { .ts data-component="general" }

Setup logs in to Cloud Pak for Data to fetch an API key and a bearer token.

**You see:**

```text
Password login failed (401)
```

**Cause.** `WXD_CPD_PASSWORD` was still the `replace-with-...` placeholder. An older version treated a placeholder as "already set" and skipped the lookup of the real password, even with `--overwrite`.

**Fix.** Update to this version of the repository: a placeholder now counts as empty, and setup reads the password from the `platform-auth-idp-credentials` secret. If `.env` holds a different, real value, setup warns, and `bin/demo setup --overwrite` refreshes it. If the admin user cannot log in, setup retries with the password from the cluster secret when `oc` is logged in.

## dbt debug fails with 401 after a second setup { .ts data-component="dbt" }

Every `bin/demo setup` asks Cloud Pak for Data for an API key.

**You see:** `dbt debug` answers 401 although it worked before.

**Cause.** You ran setup against a different env file (for example a test copy). That invalidated the key stored in your real `.env`.

**Fix.** Run `bin/demo setup` again on the real `.env`.

## dbt build finishes, then takes about 7 more minutes { .ts data-component="dbt" }

Everything is green, but the command does not return.

**You see:** the [dbt](https://docs.getdbt.com/) models and tests finish, then [OpenLineage](https://openlineage.io/docs/) tracebacks scroll by for several minutes, and the exit code is 0.

**Cause.** `OPENLINEAGE_URL` was set while [Marquez](https://marquezproject.github.io/marquez/) was not running. Each of the 46 lineage events retried the dead port for about 9 seconds. dbt itself had succeeded.

**Fix.** `scripts/02_dbt_env.sh` now checks the URL first, warns, and skips the emit. To avoid the wait, start Marquez with `bin/demo docker start lineage` or unset `OPENLINEAGE_URL`. An exit code of 0 with tracebacks above it means the build worked and only the lineage emit failed.

## dbt build skips OpenLineage with NotImplementedError { .ts data-component="marquez" }

Not observed as a failure: this is the reason a patch exists in the repository.

**You see:**

```text
NotImplementedError
```

**Cause.** The `openlineage-dbt` library does not know the `watsonx_presto` adapter. Without a patch every build would skip the lineage emit.

**Fix.** Nothing to do. `scripts/emit_openlineage_events.py` adds the adapter at run time and treats it as Trino, which gives a `trino://` namespace in Marquez. If events are missing, check that Marquez answers on <http://localhost:5010>.

## A command warns about Docker and waits 5 seconds { .ts data-component="docker" }

Some commands need Docker and say so before they continue.

**You see:** a `WARNING` block, a pause of 5 seconds, then the command carries on.

**Cause.** Docker is missing or stopped. `bin/demo setup` never failed because of it. You only need Docker for [Metabase](https://www.metabase.com/docs/latest/), Marquez, [Airflow](https://airflow.apache.org/docs/), [OpenMetadata](https://docs.open-metadata.org/) and the streaming stack. dbt, [Spark](https://spark.apache.org/docs/latest/) and the [cpdctl](https://github.com/IBM/cpdctl) path run without it.

**Fix.** Start Docker Desktop or OrbStack, or ignore the hint. Set `WXD_SKIP_DOCKER_CHECK=1` to silence the hint in setup, and `WXD_SKIP_PREFLIGHT=1` to silence all `bin/demo` preflight checks.

## Error: image wxd-flink:2.3 not found { .ts data-component="docker" }

The streaming stack uses a [Flink](https://nightlies.apache.org/flink/flink-docs-stable/) image that you build once, because the compose file refers to it by tag.

**You see:**

```text
Error: image wxd-flink:2.3 not found
```

**Cause.** The Flink image was never built.

**Fix.** Run `bin/demo streaming`, which builds `wxd-flink:2.3` when it is missing, or build it by hand with the line below. Not observed as a problem, but known from the code: `bin/demo docker build` in this version tags the Flink image `wxd-flink:1.20`, which the compose file never uses, so build the 2.3 image with the command below if the error persists.

```bash
docker build -t wxd-flink:2.3 04-confluent-streaming/confluent/flink
```

## bin/demo spark or streaming --gold only prints a payload { .ts data-component="spark" }

The run finishes in a second and no table appears.

**You see:** a JSON payload printed to the terminal and no Spark application in the watsonx.data console.

**Cause.** `WXD_SPARK_DRY_RUN` is `true` in `.env.example`, and the code defaults to a dry run. The same variable also decides whether `bin/demo streaming --gold --engine spark` really submits.

**Fix.** Set `WXD_SPARK_DRY_RUN=false` in `.env`, or preview on purpose with `bin/demo spark --dry-run`. [DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) Gold (`--engine datastage`) also looks like a dry run, because the script defaults to `--dry-run` (not observed, inferred from the code).

## Hive views are not supported { .ts data-component="spark" }

A view created by Spark cannot be read by Presto.

**You see:**

```text
Hive views are not supported
```

**Cause.** A Spark `CREATE VIEW` makes a Hive-style view that the watsonx.data Presto engine refuses to read.

**Fix.** Do not create views in Spark. The two view-shaped Gold marts of the Spark and streaming paths are created through Presto by `scripts/create_gold_views.py`, which `bin/demo spark` runs after the job finishes. Whether this limit is permanent was not confirmed with IBM.

## CREATE MATERIALIZED VIEW is not supported { .ts data-component="dbt" }

Not observed in a normal run: the macro for it exists but no model uses it.

**You see:**

```text
NOT_SUPPORTED
```

**Cause.** The Presto [Iceberg](https://iceberg.apache.org/docs/latest/) connector has no materialized views.

**Fix.** Use a regular `view` or a `table`. Do not wire `01-dbt/macros/materialized_view.sql` into the Gold models.

## dbt sl or metric queries do not run { .ts data-component="dbt" }

Not observed as an error message: this is a documented limit from the repository notes.

**You see:** the semantic layer command is not available.

**Cause.** The semantic models in `01-dbt/models/semantic_models.yml` are only checked by `dbt parse`. MetricFlow is not installed.

**Fix.** Do not expect metric queries. Use the Gold marts in Presto or Metabase.

## dbt-watsonx-presto does not install { .ts data-component="dbt" }

The adapter needs the Python version the repository pins.

**You see:** an error while running `pip install -r requirements.txt`.

**Cause.** Wrong Python version. The repository pins Python 3.11 in `.python-version`, and its notes say 3.14 breaks dbt.

**Fix.** Create the virtual environment with `python3.11 -m venv .venv`, activate it, and install again.

## Connection refused or a TLS error on Presto { .ts data-component="dbt" }

Your token or your certificate is out of date, or the certificate was never written.

**You see:**

```text
Connection refused
```

**Cause.** The bearer token lives about 12 hours, or `certs/watsonxdata-ca.pem` is missing.

**Fix.** Run `bin/demo setup` again, with the connection JSON in place. A single expired token can be refreshed with `python3 scripts/00b_get_token.py --export`. If the cluster address does not resolve at all, `python3 scripts/check_hosts.py` tells you which route name is missing in your hosts file.

## bin/demo ingest finds no files { .ts data-component="general" }

The cpdctl path reads the CSV files from [MinIO](https://min.io/docs/minio/linux/index.html).

**You see:** the ingestion jobs fail or find nothing to load.

**Cause.** `bin/demo ingest` does not upload the CSV files. The upload belongs to the Spark path (`03a_upload_spark_assets.py`).

**Fix.** Run `bin/demo spark` once, or `python3 scripts/03a_upload_spark_assets.py`, and then `bin/demo ingest --wait`. The `cpdctl` program must be on your PATH.

## The MinIO route and the .env example disagree about http and https { .ts data-component="minio" }

The streaming stack needs the MinIO route over HTTPS.

**You see:** a comment or example value in `.env.example` that says plain `http://`.

**Cause.** The example comment is older than the code. `expose_minio_route.sh` now creates an HTTPS route that redirects plain requests, and `start.sh` requires `https` plus a Java truststore.

**Fix.** Run `bash 04-confluent-streaming/confluent/scripts/expose_minio_route.sh` once before `bin/demo streaming --silver`. The truststore is built for you by `04-confluent-streaming/confluent/scripts/build_truststore.sh`. When the `oc` program is missing, set `WXD_ROUTER_CA_FILE` to the ingress certificate file.

## Flink jobs stop working after a setup run { .ts data-component="confluent" }

Not observed, taken from the code: the setup command restarts some containers on purpose.

**You see:** the Flink jobs are gone after you changed an object store value.

**Cause.** When the object store settings in `.env` change, `bin/demo setup` recreates the running Iceberg REST and Flink containers. Running Flink jobs do not survive that.

**Fix.** Submit the jobs again with `bin/demo streaming --silver`.

## Marquez does not start on port 5000 { .ts data-component="marquez" }

Not observed, taken from a comment in the compose file.

**You see:** a port conflict on 5000 on macOS.

**Cause.** macOS uses port 5000 for AirPlay.

**Fix.** The demo already uses 5010 for the Marquez API (`MARQUEZ_PORT`). Keep it, and send events to <http://localhost:5010>.

## PostgreSQL 18 containers fail on an old volume { .ts data-component="docker" }

Not observed as an error text. The image notes say [PostgreSQL](https://www.postgresql.org/docs/) 18 mounts its volume one level higher than version 16.

**You see:** a database container that restarts, after you upgraded from an older checkout.

**Cause.** PostgreSQL 18 uses `/var/lib/postgresql` as the mount point, so volumes from earlier versions cannot be reused.

**Fix.** Start from empty volumes: `bin/demo reset --docker --dry-run` first, then `bin/demo reset --docker`.

## OpenMetadata will not start and mentions OM_FERNET_KEY { .ts data-component="openmetadata" }

OpenMetadata encrypts stored connection secrets with a key that setup creates for you.

**You see:**

```text
An OpenMetadata database already exists but OM_FERNET_KEY is not in .env.
```

**Cause.** The catalog database from an earlier start exists, but its key is not in `.env` any more.

**Fix.** Put the original key back as `OM_FERNET_KEY=<the key it was created with>` in `.env`, or reset the catalog and start again with `bin/demo docker start catalog`.

## Governance import succeeds but the UI shows 0 artifacts { .ts data-component="ikc" }

The import and publish calls returned success. Terms, data classes, classifications and categories are `PUBLISHED` when read by their direct endpoints, yet the catalog screens are empty.

**You see:** `bin/demo governance` ends with success (15 terms, 15 data classes, 2 classifications, 6 categories, 1 masking rule imported), and the user interface and `--verify-only` show 0 artifacts.

**Cause.** The search index of the cluster was not filled for glossary artifacts. `/v3/search` returned only the data protection rule, not even the 165 built-in data classes. This is a cluster-side indexing problem. The first version of the script read the same index, so a count of 0 still ended in "verified".

**Fix.** The verify step now reads the direct artifact endpoints, fails when an expected artifact is not published, and prints a `WARNING` when the artifact API and the search index disagree. If the screens stay empty while `bin/demo governance --verify-only` shows `published(api)` complete, the governance search index of the cluster needs a repair or a re-index. That is a cluster action, not a script fix.

## Listing categories returns 403 { .ts data-component="ikc" }

The category list is blocked even for an administrator, but single categories can be read.

**You see:**

```text
403
```

for `GET /v3/categories` (the list), also for the admin user who has the `manage_categories` permission.

**Cause.** The list call is not allowed on this cluster. Reading one category by its id works.

**Fix.** Nothing to do: the script follows each term, classification and data class up its `parent_category` chain and reads every parent by id. A category with nothing below it cannot be seen this way and is reported as unconfirmed, not as a failure.

## Other users see none of the imported categories { .ts data-component="ikc" }

Categories you create in the user interface behave differently from categories that come from the CSV import.

**You see:** the admin sees the categories, other users see none.

**Cause.** The CSV import only adds the owner. The interface also adds an "all users as viewer" access rule and indexes the category at once.

**Fix.** `bin/demo governance` ends with a "share categories" step that adds the viewer rule for all users to each category it provisioned. Re-running is safe: categories that already have the rule are left alone.

## The DataStage script says the project or connection was not found { .ts data-component="ikc" }

`create_medallion_flows_v2.py` stops before it builds anything.

**You see:**

```text
project 'ibmas-dlh-medallion-project' not found - run: bin/demo ikc setup
```

(or the same for the connection `ibmas-watsonx-data-presto-con`).

**Cause.** The script looks the project and the connection up by name (`WXD_CPD_PROJECT`, `WXD_CPD_CONNECTION`). Neither exists on this cluster yet, or your `.env` names a different one. Not run against a cluster for this rebuild; read from the code.

**Fix.** Run `bin/demo ikc setup`, or set the two names to objects that exist. You can also set `WXD_DATASTAGE_PROJECT_ID` and `WXD_DATASTAGE_CONNECTION_ID` to skip the lookup.

## DataStage Gold for Confluent asks for a project id { .ts data-component="confluent" }

`bin/demo streaming --gold --engine datastage` stops because `WXD_DATASTAGE_PROJECT_ID` is required.

**Cause.** `.env.example` now ships `WXD_DATASTAGE_PROJECT_ID` empty. The five-flow script looks the project up by name, but `create_datastage_flow.py` of the [Apache Kafka](https://docs.confluent.io/platform/current/overview.html) based Confluent path still reads the id from `.env` and requires it (read from the code, not run).

**Fix.** Copy the project id from the project's page in Software Hub into `WXD_DATASTAGE_PROJECT_ID`.

## bin/demo ikc setup warns about a missing category or fails on the connection { .ts data-component="ikc" }

**You see:** a note that the category `Retail Medallion Lakehouse` was not found, or `connection create FAILED` / `DSD create FAILED` with an HTTP status.

**Cause.** The category exists only after `bin/demo governance` has run, so the enrichment is created without a category scope. A DSD failure can mean that Software Hub already holds a data source definition for the same Presto host (the sibling demo may have created it; see [Running both demos](parallel-demos.md)). The script goes on with the next step. Read from the code, not observed.

**Fix.** Run `bin/demo governance`, then `bin/demo ikc setup --run`. For a DSD clash, point `WXD_CPD_DSD` at the existing definition's name.

## Databand fails on Airflow with Failed to modify for tracking { .ts data-component="airflow" }

Observed once with the open-source `dbnd-airflow` package on the Airflow of this workshop at the time (3.2), not re-tested on the pinned 3.3.2.

**You see:**

```text
DBND: Failed to modify <task> for tracking
```

**Cause.** The Airflow integration of the open-source `dbnd` code documents itself as tested on Airflow 1.10 only. Whether IBM's commercial Databand product has a fix was not confirmed.

**Fix.** Use only the dbt-level reporting (`scripts/report_dbt_to_databand.py`, active when `DBND__CORE__DATABAND_URL` is set). Do not promise Databand monitoring of an Airflow 3 DAG before IBM confirms a release.

## dbt runs with --threads but the cluster aborts connections { .ts data-component="dbt" }

Not observed in this repository's own run; the advice comes from the project notes (`CLAUDE.md`).

**You see:** connection aborts while dbt builds several models at once.

**Cause.** The cluster is under load and four dbt threads are too many.

**Fix.** Run `bin/demo dbt run --threads 2`.

---

If your problem is not here, read [Check that it works](verify.md) to see which check fails first, or [Scripts and automation](demo/scripts.md) for what each command does. Next: [Step 1 of the walkthrough, The data and the medallion idea](demo/foundations.md), or [Stop and clean up](cleanup.md) when you are done.

Official documentation of the products named on this page: [dbt-watsonx-presto](https://docs.getdbt.com/docs/core/connect-data-platform/watsonx-presto-setup).

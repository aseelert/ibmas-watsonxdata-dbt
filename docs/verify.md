# Check that it works

Starting is easy; knowing that it worked is the interesting part. This page gives you nine checks, from "can I connect?" to "do five different tools agree on the same revenue numbers?". Each one takes a few minutes, says what to look at and what it proves. Checks 1 to 4 need only the dbt path from the [Quick start](quickstart.md); the rest need the optional parts you started. Screenshots use demo data only, and [Troubleshooting](troubleshooting.md) has the error messages when a check fails.

## 1. The connection: is `.env` healthy?

Two read-only commands check your settings and the link to Presto before anything is built. The [Full .env example](configure.md#full-env-example) shows what a complete file looks like.

```bash
bin/demo doctor
bin/demo dbt debug
```

**What to look at:** `doctor` ends with a line saying no problems were found, or lists warnings with the exact fix for each. `dbt debug` ends with all checks passed, including the connection to Presto.

**What this proves:** the host, API key, instance id and certificate in `.env` work. If not, run `bin/demo setup` again and see [Troubleshooting](troubleshooting.md).

## 2. The dbt tests

This runs every data test of the dbt project against the tables you built.

```bash
bin/demo dbt test
```

**What to look at:** every test passes and there are no errors. The project has 34 tests (not null, unique, relationships, accepted values) on the bronze, silver and gold models. The last recorded full run in the author's checkout passed all of them.

**What this proves:** keys are unique, orders point at real customers, order status values are known, and nothing is missing where it must not be.

## 3. The Gold marts

This prints the business results so you can read them yourself.

```bash
bin/demo query
```

**What to look at:** three tables print: daily sales (one row per day and category), category performance (one row per category) and customer 360 (one row per customer, 50 customers).

**What this proves:** the Gold layer exists and has data. The marts are `dbt_demo_gold.gold_daily_sales` (a table) and `gold_category_performance` and `gold_customer_360` (views).

## 4. The dashboard: Metabase

Open <http://localhost:3000> after `bin/demo docker start metabase`.

![Metabase home page after the first start, offering explorations of the dbt_demo_bronze schema of the watsonx.data (Presto) data source](assets/images/screenshots/metabase-home.png)

**What to look at:** the data source `watsonx.data (Presto)` exists and the dashboard `watsonx.data Medallion Demo` has up to three charts called *Daily Net Revenue by Category* for dbt, Spark and Confluent. A chart is empty when its path has not been built yet.

**What this proves:** Metabase reads the Iceberg tables live through Presto. The screenshot shows the home page, not the dashboard.

## 5. The paths agree: reconcile the Gold marts

This is the check that matters most for this workshop: it compares the Gold tables of the paths you built.

```bash
bin/demo validate
```

To compare only some paths:

```bash
bin/demo validate --paths dbt,spark
```

**What to look at:** a name map lists the table of each path for each mart, then a parity table with PASS or FAIL per mart and path. The script compares dbt, Spark and Confluent with a symmetric `EXCEPT` in both directions, and exits with an error if any mart differs. It compares only these three paths: cpdctl has no Gold and DataStage is not part of the script.

**What this proves:** the same four CSV files give the same business result, whichever engine built it. The Silver layers are not identical across paths (the Spark Silver tables, for example, skip a few filters and a `transformed_at` column), only Gold is compared.

## 6. The schedule: Airflow

Open <http://localhost:8082> after `bin/demo docker start airflow` (lab login `admin` / `admin`).

![The Airflow DAG list with the two DAGs dbt_medallion_hourly and spark_medallion_hourly, each scheduled hourly](assets/images/screenshots/airflow-dags.png)

**What to look at:** the two DAGs `dbt_medallion_hourly` and `spark_medallion_hourly`. They start paused; switch one on or trigger it with the play button, then watch the tasks turn green.

**What this proves:** the same paths can run on a schedule. Airflow adds no data logic of its own.

## 7. Runtime lineage: Marquez

Set `OPENLINEAGE_URL=http://localhost:5010` in `.env`, start `bin/demo docker start lineage`, run `bin/demo dbt build` again and open <http://localhost:3001>.

![Marquez job graph of the dbt run: Bronze, Silver and Gold datasets in the iceberg_data catalog connected by dbt run jobs](assets/images/screenshots/marquez-runtime-lineage.png)

**What to look at:** namespace `dbt_demo`, a graph that goes from the bronze tables through silver to the three Gold tables.

**What this proves:** dbt reported what it read and wrote. Without `OPENLINEAGE_URL`, dbt runs normally and sends nothing.

## 8. The catalog: OpenMetadata

The catalog ingests the table definitions and the dbt run artifacts so you can browse them.

```bash
bin/demo docker start catalog
bin/demo catalog
```

Open <http://localhost:8585> and search for `gold_daily_sales`.

![OpenMetadata page of the table gold_daily_sales with its lineage from silver_sales_enriched to gold_category_performance](assets/images/screenshots/openmetadata-lineage.png)

**What to look at:** the table under `watsonxdata-presto / iceberg_data / dbt_demo_gold`, the **Lineage** tab and the dbt tab. The catalog also ingests the Spark and Confluent schemas, but not the DataStage ones.

**What this proves:** the catalog knows the tables and their lineage from the dbt artifacts.

## 9. Governance: IBM Knowledge Catalog

This check reads the governance model in IBM Knowledge Catalog and does not change it.

```bash
bin/demo governance --verify-only
```

**What to look at:** the script reports for each of the six stages (categories, classifications, terms, data classes, reference data, rules) whether the artifacts from `08-governance/governance/ikc/` exist in IBM Knowledge Catalog. Use `bin/demo governance --dry-run` first if you have not provisioned yet. This check needs a Software Hub login and was not run for this rebuild of the docs.

**What this proves:** the business glossary and rules your tables will be tagged with are in place.

To look at the project, connection, data source definition, metadata import and enrichment as well, run:

```bash
bin/demo ikc verify
```

It looks each object up by name and changes nothing. It prints what is present and what a `setup` would create, and exits with an error only when the project is missing. It does not check that the import and enrichment jobs finished; open the project in IBM Knowledge Catalog for that. This was not run against a cluster for this rebuild of the docs.

Something does not look like this? See [Troubleshooting](troubleshooting.md).

Official documentation of the products named on this page: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonxdata), [Presto](https://prestodb.github.io/docs/current/), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://docs.confluent.io/platform/current/overview.html), [IBM DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [Apache Airflow](https://airflow.apache.org/docs/), [Metabase](https://www.metabase.com/docs/latest/), [Marquez](https://marquezproject.github.io/marquez/), [OpenMetadata](https://docs.open-metadata.org/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x).

Next: [Stop and clean up](cleanup.md), or [Troubleshooting](troubleshooting.md) if a check failed.

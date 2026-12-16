# watsonx.data dbt Workshop

**One small online shop, five different ways to build the same sales report, and one place to compare the results, for customers who want to see what a lakehouse does and engineers who want to run it.**

Imagine a shop with 50 customers, 20 products and 500 orders. Five teams each turn the same four data files into the same sales report, every team with a different tool. Do the numbers match? Which way is simpler, faster to change, easier to govern? This demo, built on IBM watsonx.data (the software edition on IBM Software Hub, formerly Cloud Pak for Data), lets you see that side by side. That matters if you are choosing how to build your own bronze, silver and gold data layers, because you can judge the approaches on one data set instead of on slides.

!!! abstract "In one minute"
    * **What goes in:** four small CSV files (customers, products, orders, order items; 1,704 rows).
    * **What you can compare:** dbt, Spark, Kafka with Flink, cpdctl and DataStage, each writing its own schemas into one Iceberg catalog.
    * **What you see at the end:** the same three Gold tables from three paths, a dashboard, lineage graphs and a governance model.
    * **What you need:** a running watsonx.data. This project talks to it, it does not install it. It is a lab and workshop demo, not a production template.

!!! note "Medallion in one line"
    Data moves through three layers. **Bronze** keeps the raw rows plus a few audit columns, **Silver** cleans and joins them, **Gold** holds the answers the business asks for: daily sales, category performance, customer 360.

## What you will see

Four things, from the simple to the detailed. Each card opens the page that shows it.

<div class="grid cards" markdown>

-   **One data set**

    ---

    Four CSV files about one retail shop. Small enough to read, big enough to be real.

    [Open: Step 1: The data](demo/foundations.md)

-   **Several ways to build it**

    ---

    dbt is the reference path. Spark, Kafka with Flink, cpdctl and DataStage each build the same layers their own way.

    [Open: The flow at a glance](#the-flow-at-a-glance)

-   **The same answers, compared**

    ---

    A script compares the Gold tables of the dbt, Spark and Confluent paths. Do they agree?

    [Open: Check 5: the paths agree](verify.md#5-the-paths-agree-reconcile-the-gold-marts)

-   **Dashboards, lineage and governance**

    ---

    Metabase shows the daily revenue of each path. Marquez and OpenMetadata draw where the data came from.

    [Open: Check that it works](verify.md)

</div>

=== "For a customer"

    You do not need to know dbt, Spark, Kafka or Flink. Read this page, look at the flow picture and the screenshots in [Check that it works](verify.md), and you will understand what the demo shows. Nothing has to be installed.

=== "For an engineer"

    You run the dbt path first: the next pages take you from nothing to a running build, step by step. The other paths are optional extras you add when you are curious. All settings live in one `.env` file; the [Full .env example](configure.md#full-env-example) shows every one.

## Choose your path

Pick the card that matches what you want to do right now. You do not need to install anything to just look. The times are estimates, not measurements.

<div class="grid cards" markdown>

-   **Just look** (5 minutes)

    Read this page, then the screenshots.

    [Open: Check that it works](verify.md)

-   **Run it yourself** (about 30 to 60 minutes once your cluster login works, estimate)

    Defaults only: clone, prepare `.env`, build.

    [Open: Quick start](quickstart.md)

-   **Change a setting** (10 minutes)

    Schemas, ports, or real Spark submits.

    [Open: Configure](configure.md)

-   **Understand it step by step** (an afternoon)

    The guided walkthrough has 12 steps.

    [Open: Step 1: Foundations](demo/foundations.md)

-   **Present it to a customer** (20 minutes of preparation)

    The flow picture below, the dashboard and the reconciliation (checks 4 and 5).

    [Open: Check that it works](verify.md)

-   **Run it next to the manufacturing demo** (10 minutes)

    Both demos can share one cluster.

    [Open: Running both demos](parallel-demos.md)

-   **Fix an error**

    Find your symptom, read the cause and the fix.

    [Open: Troubleshooting](troubleshooting.md)

</div>

## The details for engineers

From here on the page is the exact version: the flow, the five paths, every component with its version, and the products explained in short.

### The flow at a glance

Read the picture from left to right: each row is one path from the four CSV files to Bronze, Silver and Gold, and the last column is the dashboard. Click a box to open the page that explains it; the table below lists the same boxes in reading order.

--8<-- "docs/snippets/overview-flow.html"

--8<-- "docs/snippets/overview-flow-steps.md"

Every row writes into its own schemas, so a table in `dbt_demo_gold` and one in `spark_demo_gold` can be compared directly. The dashed line shows the one dependency between paths: DataStage reads the raw tables that `dbt seed` creates.

#### The paths, exactly

There is no setting that selects "the" path. A path is simply the command you run. The code knows these five:

| Path | Command | Writes to | Wired into `bin/demo` | Compared by `bin/demo validate` |
|---|---|---|---|---|
| dbt (reference) | `bin/demo dbt seed`, `bin/demo dbt build` | `dbt_demo_raw`, `_bronze`, `_silver`, `_gold` | yes | yes |
| Spark | `bin/demo spark` | `spark_demo_bronze`, `_silver`, `_gold` | yes | yes |
| Confluent (Kafka and Flink) | `bin/demo streaming`, then `--silver`, then `--gold` | `confluent_demo_silver`, `confluent_demo_gold` | yes | yes |
| cpdctl ingestion | `bin/demo ingest` | `spark_demo_cpdctl_raw` (raw only) | yes | no (it has no Gold) |
| DataStage | `python scripts/datastage/create_medallion_flows_v2.py` | `datastage_demo_bronze_v2`, `_silver_v2`, `_gold_v2` | no (separate script) | no |

Older pages and the repository's `CLAUDE.md` speak of "three", "four" or "five" paths. They count differently: three Gold paths are compared, four are started through `bin/demo`, five exist in the code. DataStage is also the alternative Gold engine of the Confluent path (`bin/demo streaming --gold --engine datastage`), and the Confluent Gold stage uses Spark by default. The comparison itself is done by `scripts/reconcile_gold.py` for `dbt`, `spark` and `confluent`. See [Check that it works](verify.md).

## What you get

The table lists every part in the order the data meets it, with the version pinned in the code and where it runs. Only the cluster side is yours to provide.

| Component | What it does | Version | Where it runs | Learn more |
|---|---|---|---|---|
| watsonx.data (Presto, Spark, Iceberg catalog `iceberg_data`, MinIO bucket `iceberg-bucket`) | Stores the tables and runs the SQL and Spark jobs | not pinned (you bring it) | Your cluster, not started by this repo | [IBM docs](https://www.ibm.com/docs/en/watsonxdata) |
| dbt (`dbt-core`, `dbt-watsonx-presto`) | The reference path: loads the CSVs as seeds, builds bronze, silver and gold, runs 34 tests | `dbt-core` 1.12 to below 2.0, adapter 0.1.2 | Your computer (Python 3.11 virtual environment) | [dbt docs](https://docs.getdbt.com/) |
| Spark job | Second path: reads the CSVs from MinIO and builds the three layers in PySpark | job code in the repo; `openlineage-spark` 1.32.0 | watsonx.data Spark engine | [Spark docs](https://spark.apache.org/docs/latest/) |
| Kafka, Schema Registry, Kafbat UI | Third path, event side: the CSV rows become Avro messages | Confluent Platform images 8.3.2, Kafbat v1.5.0 | Docker on your computer | [Confluent docs](https://docs.confluent.io/platform/current/overview.html) |
| Flink and the Iceberg REST catalog | Turn the topics into Silver Iceberg tables | Flink 2.3.0 (image `wxd-flink:2.3`), Iceberg 1.12.0 | Docker on your computer | [Flink docs](https://nightlies.apache.org/flink/flink-docs-stable/) |
| `cpdctl` ingestion | Fourth path: watsonx.data native ingestion of the CSVs, raw only | binary, not pinned | Your computer; the job runs in watsonx.data | [cpdctl](https://github.com/IBM/cpdctl) |
| DataStage | Fifth path: five visual flows that read `dbt_demo_raw` and build the three layers | CPD service, not pinned | Your cluster | [IBM docs](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) |
| Metabase | Dashboard with one daily-revenue chart per path (dbt, Spark, Confluent) | v0.64.2.5 | Docker on your computer | [Metabase docs](https://www.metabase.com/docs/latest/) |
| Airflow | Runs the dbt and the Spark path every hour | 3.3.2 | Docker on your computer | [Airflow docs](https://airflow.apache.org/docs/) |
| Marquez (OpenLineage) | Runtime lineage of dbt and Spark runs | 0.51.1 | Docker on your computer | [OpenLineage](https://openlineage.io/docs/) |
| OpenMetadata | Catalog, dbt lineage, glossary | 2.0.5 (Elasticsearch 9.3.0) | Docker on your computer | [OpenMetadata docs](https://docs.open-metadata.org/) |
| IBM Knowledge Catalog | Governance model: categories, terms, classifications, data classes, rules | CPD service, not pinned | Your cluster | [IBM docs](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) |
| PostgreSQL | Local metadata databases; an optional reporting copy of the dbt Gold tables on the cluster | 18.6 (local containers) | Docker, and your cluster | [PostgreSQL docs](https://www.postgresql.org/docs/) |

All local containers belong to one Docker Compose project, `ibmas-watsonxdata-dbt`, and start only when you ask for them. The full list of images, ports and volumes is in [Reference](reference.md).

## The products in short

If any of these names is new to you, this is the short version of each one and where to read more. You do not need to know them before you start.

<!-- products:start (written by scripts/stack-doc.py, do not edit by hand) -->
Short briefings on every product in this project, for readers who meet them for the first time. Each name links to its official documentation.

| Product | What it is | What it does here | Official documentation |
|---|---|---|---|
| **IBM watsonx.data** | A lakehouse: one place that stores your data as open files in object storage and lets several engines (SQL, Spark) work on the same tables. Here it is the software edition that runs on your own OpenShift cluster. | Hosts everything this project writes: the Iceberg catalog iceberg_data, the Presto and Spark engines and the MinIO bucket iceberg-bucket. The repository uses it but never installs it. | [IBM watsonx.data docs](https://www.ibm.com/docs/en/watsonxdata) |
| **Presto** | A fast SQL engine that reads tables where they are stored, without copying them first. | Runs the SQL of the dbt path, the Gold views of the Spark and Confluent paths, Metabase queries and the reconciliation. | [Presto docs](https://prestodb.github.io/docs/current/) |
| **Apache Spark** | An engine that splits a big data job into many small tasks and runs them in parallel. You write the job in Python (PySpark). | Second path: one PySpark job builds bronze, silver and gold. It also builds the Gold tables of the Confluent path. | [Apache Spark docs](https://spark.apache.org/docs/latest/) |
| **Apache Iceberg** | An open table format: ordinary Parquet files plus metadata that gives them tables, schema changes and time travel. | The format of every table in every schema of this project. | [Apache Iceberg docs](https://iceberg.apache.org/docs/latest/) |
| **MinIO** | Object storage that speaks the Amazon S3 protocol: files in buckets instead of a disk. | Holds the Iceberg files (bucket iceberg-bucket) and the CSV files the Spark and cpdctl paths read. | [MinIO docs](https://min.io/docs/minio/linux/index.html) |
| **dbt** | A tool that turns SQL files into tables. You write a SELECT per table; dbt runs them in the right order and runs tests on the result. | The reference path: loads the four CSV files as seeds and builds bronze, silver and gold with 34 tests. | [dbt docs](https://docs.getdbt.com/) |
| **dbt-watsonx-presto** | The plug-in that lets dbt talk to Presto on watsonx.data. | Connects dbt to the Presto engine with your API key and instance id. | [dbt-watsonx-presto docs](https://docs.getdbt.com/docs/core/connect-data-platform/watsonx-presto-setup) |
| **cpdctl** | IBM's command line tool for Cloud Pak for Data and watsonx.data. | Fourth path: starts watsonx.data native ingestion jobs that load the CSV files into raw tables. | [cpdctl docs](https://github.com/IBM/cpdctl) |
| **Apache Kafka** | A log of messages that programs write to and read from, in order and in real time. Confluent Platform is the distribution used here. | Third path: a script sends the CSV rows as messages into Kafka topics. | [Apache Kafka docs](https://docs.confluent.io/platform/current/overview.html) |
| **Schema Registry** | A small service that stores the exact shape (schema) of every message, so writers and readers agree. | Stores the Avro schemas of the raw topics. | [Schema Registry docs](https://docs.confluent.io/platform/current/schema-registry/index.html) |
| **Apache Flink** | An engine that processes a stream of messages continuously and can write the result to tables. | Cleans the topics with Flink SQL and writes the Silver Iceberg tables of the Confluent path. | [Apache Flink docs](https://nightlies.apache.org/flink/flink-docs-stable/) |
| **Kafbat UI** | A web page to look at Kafka topics and messages. | Lets you see the raw and silver topics of the Confluent path. | [Kafbat UI docs](https://github.com/kafbat/kafka-ui) |
| **IBM DataStage** | IBM's visual tool for building data flows by drawing them instead of writing code. | Fifth path: five flows read dbt_demo_raw and write bronze, silver and gold. It is also the alternative Gold engine of the Confluent path. | [IBM DataStage docs](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) |
| **Apache Airflow** | A scheduler that runs steps in a fixed order and on a timetable, and shows each run. | Runs the dbt path and the Spark path every hour (two DAGs). | [Apache Airflow docs](https://airflow.apache.org/docs/) |
| **Metabase** | A dashboard tool: you ask questions of the data and get charts, without writing code. | Shows the daily revenue of the dbt, Spark and Confluent paths next to each other. | [Metabase docs](https://www.metabase.com/docs/latest/) |
| **OpenLineage** | OpenLineage is an open standard for reporting which data a job read and wrote. Marquez is the web page that collects and draws those reports. | dbt and Spark runs send lineage events to Marquez, which draws the table graph. | [OpenLineage docs](https://openlineage.io/docs/) |
| **Marquez** | The open source server and web page that store OpenLineage events and draw them as a graph. | Runtime lineage of the dbt and Spark runs (local container; Spark reports to an in-cluster Marquez). | [Marquez docs](https://marquezproject.github.io/marquez/) |
| **OpenMetadata** | A catalog: a searchable inventory of your tables, owners, glossary terms and lineage. | Ingests the watsonx.data tables, the Metabase dashboards and the dbt artifacts. | [OpenMetadata docs](https://docs.open-metadata.org/) |
| **IBM Knowledge Catalog** | IBM's governance catalog: business terms, data classes and rules that describe and protect data. | bin/demo governance provisions the governance model (categories, terms, classifications, data classes, rules) there. | [IBM Knowledge Catalog docs](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) |
| **PostgreSQL** | A widely used open source database. | Stores the metadata of Metabase, Airflow and Marquez locally, and an optional reporting copy of the dbt Gold tables on the cluster. | [PostgreSQL docs](https://www.postgresql.org/docs/) |
<!-- products:end -->

## Your path through this site

Read the pages in this order the first time; each one ends where the next begins.

1. [What you need](requirements.md): the cluster, the computer and the tools.
2. [Quick start](quickstart.md): clone, prepare `.env`, build the dbt path, then the optional paths.
3. [Configure](configure.md): every option, what it needs and what it creates.
4. [Check that it works](verify.md): tests, dashboard, reconciliation, lineage, governance.
5. [Stop and clean up](cleanup.md).
6. [Troubleshooting](troubleshooting.md) when something goes wrong.

After that, the deeper pages in [Reference](reference.md).

## Related repositories

This project has one sibling with a different dataset and a different goal.

| Repository | What it is | Documentation |
|---|---|---|
| [ibmas-watsonxdata-dbt](https://github.com/aseelert/ibmas-watsonxdata-dbt) | This project: retail data (1,704 rows), five paths compared side by side | this site |
| [ibmas-manufacturing-lakehouse-ikc](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc) | The sibling manufacturing demo: different data (4 files, about 75,000 rows), dbt only transforms there and cpdctl loads the raw layer, plus German-language governance in IBM Knowledge Catalog | [IKC site](https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/) |

The one-line difference: this repo compares **how** the same retail data is loaded and transformed; the sibling repo takes manufacturing data **through governance**. Both talk to the same kind of cluster and can run side by side, as described in [Running both demos](parallel-demos.md).

Next: [What you need](requirements.md).

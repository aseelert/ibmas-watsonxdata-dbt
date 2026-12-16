# Naming conventions

**Reference.** Where is my data? This page lists the exact schemas, tables, buckets and topics each path creates, so you can find them in [Presto](https://prestodb.github.io/docs/current/), [MinIO](https://min.io/docs/minio/linux/index.html) or [Kafka](https://docs.confluent.io/platform/current/overview.html). It helps most when you run more than one path or both demos. The settings behind the names are in the [full .env example](../configure.md#full-env-example).

## One catalog, one bucket, one schema family per path

Every path writes to the same [Iceberg](https://iceberg.apache.org/docs/latest/) catalog and the same MinIO bucket and keeps its own schema names, so that results never overwrite each other. Read the table from left to right: the path, the schemas it creates, and the setting that changes the prefix.

| Path | Schemas in `iceberg_data` | Table prefix | Setting that changes it |
|---|---|---|---|
| [dbt](https://docs.getdbt.com/) and Presto | `dbt_demo_raw`, `dbt_demo_bronze`, `dbt_demo_silver`, `dbt_demo_gold` | `raw_`, `bronze_`, `silver_`, `gold_` | `WXD_SCHEMA` (base) or `WXD_RAW_SCHEMA` and so on |
| [Spark](https://spark.apache.org/docs/latest/) | `spark_demo_bronze`, `spark_demo_silver`, `spark_demo_gold` | `bronze_`, `spark_silver_`, `spark_gold_` | `WXD_SPARK_SCHEMA` (base) |
| [cpdctl](https://github.com/IBM/cpdctl) (raw only) | `spark_demo_cpdctl_raw` | none: `customers`, `products`, `orders`, `order_items` | `WXD_INGEST_SCHEMA` |
| Kafka, [Flink](https://nightlies.apache.org/flink/flink-docs-stable/), then Spark or [DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) | `confluent_demo_silver`, `confluent_demo_gold` | `confluent_silver_`, `confluent_gold_` | `CONFLUENT_SILVER_SCHEMA`, `CONFLUENT_GOLD_SCHEMA` |
| DataStage | `datastage_demo_bronze_v2`, `datastage_demo_silver_v2`, `datastage_demo_gold_v2` | the same names as dbt, no prefix | fixed in `scripts/datastage/create_medallion_flows_v2.py` |

The catalog is `iceberg_data` and the bucket is `iceberg-bucket`. The Spark job reads its CSV files from `s3a://iceberg-bucket/spark_demo/raw/` and its code from `s3a://iceberg-bucket/spark_demo/app/`. Each schema keeps its files in `<schema>/` at the root of the bucket.

Two things are easy to miss. The Spark path has no raw schema and it reads the CSV files, not the dbt raw tables. The streaming path has no Bronze schema: the Kafka topics play that role.

## The tables of each layer

The same four seed files (customers, products, orders, order items) become these tables. The last column says how the table is built.

| Layer | dbt | How it is built |
|---|---|---|
| Raw | `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items` | `dbt seed` from `01-dbt/seeds/` |
| Bronze | `bronze_customers`, `bronze_products`, `bronze_orders`, `bronze_order_items` | one `select` per seed plus four audit columns |
| Silver | `silver_customers`, `silver_products`, `silver_orders`, `silver_order_items`, `silver_sales_enriched`, `time_spine_daily` | cleaned tables, then three inner joins |
| Gold | `gold_daily_sales` (table), `gold_category_performance` (view), `gold_customer_360` (view) | business marts |

That is 17 relations in total: 4 seeds, 4 Bronze, 6 Silver and 3 Gold. Spark and the streaming path build the same Gold marts under their own prefixes, and the two view-shaped marts are created through Presto by `scripts/create_gold_views.py`. The Spark Silver tables have fewer columns than the dbt ones (no `transformed_at`) and apply fewer filters; the row counts match only because the seed data is clean.

## The four audit columns of Bronze

Bronze keeps a record of how a row arrived. dbt and Spark add the same four columns.

| Column | dbt value | Spark value |
|---|---|---|
| `_ingested_at` | current timestamp | current timestamp |
| `_ingested_by` | `dbt seed` | `spark job` |
| `_source_file` | for example `raw_customers.csv` | the CSV file name |
| `_ingest_batch_id` | `demo_seed_batch`, or `WXD_INGEST_BATCH_ID` | `spark_demo_batch`, or `WXD_SPARK_INGEST_BATCH_ID` |

## Kafka, Flink and Compose names

The streaming path uses these names. Topics are not prefixed, so another project that uses topics with the same names on the same Kafka would collide.

| What | Names |
|---|---|
| Topics (8, one partition) | `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items`, and the same four with `silver_` |
| [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html) subjects | `<topic>-value` |
| Flink jobs | `kafka-raw-to-silver :: <entity>` and `kafka-silver-to-iceberg :: <entity>` |
| Flink consumer groups | `flink-raw-<entity>` and `flink-iceberg-<entity>` |
| Compose project (all stacks) | `ibmas-watsonxdata-dbt` |
| Network of the streaming stack | `confluent-network` |

## Setting prefixes

Settings group by prefix, which helps you to find them in the [full .env example](../configure.md#full-env-example).

| Prefix | What it holds |
|---|---|
| `WXD_` | [watsonx.data](https://www.ibm.com/docs/en/watsonxdata), dbt, Cloud Pak for Data, the object store |
| `WXD_SPARK_`, `WXD_INGEST_` | the Spark path and the cpdctl path |
| `WXD_OBJECT_STORE_` | MinIO endpoint and keys |
| `CONFLUENT_` | the streaming schemas and the Gold engine switch |
| `PG_` | the optional [PostgreSQL](https://www.postgresql.org/docs/) reporting copy |
| `MB_` | [Metabase](https://www.metabase.com/docs/latest/) |
| `OPENLINEAGE_` | where lineage events go |

## Where to go next

Back: [Image versions](image-versions.md)  
Next: [Glossary](glossary.md)

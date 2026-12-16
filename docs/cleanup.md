# Stop and clean up

You can stop the demo for the night or wipe it clean for the next audience. The demo keeps its state in three separate places (Docker containers on your computer, schemas in watsonx.data, and files in the MinIO bucket), so stopping and removing are two different things. This page shows the safe way to stop, the commands to remove everything, and what stays behind. To start again afterwards, go back to the [Quick start](quickstart.md).

## Stop, keep the data

This stops the local containers and keeps all data, so you can continue later.

```bash
bin/demo docker stop
```

This stops the containers of all five local stacks (Metabase, Airflow, Marquez, OpenMetadata, streaming) and keeps their volumes, so the next `bin/demo docker start` continues where you left off. To stop one stack, name it: `bin/demo docker stop metabase`. The tables in watsonx.data are untouched.

To stop only the Kafka and Flink containers: `bin/demo streaming --stop`.

## Remove everything

Preview first. This changes nothing:

```bash
bin/demo reset --all --dry-run
```

Then run it, or pick one part:

```bash
bin/demo reset --all -y
```

| Option | Removes |
|---|---|
| `--docker` | The demo containers, their named volumes, the locally built Airflow image, and the OpenMetadata data folder `07-openmetadata/openmetadata/docker-volume` |
| `--schemas` | The watsonx.data schemas of the dbt, Spark, cpdctl and Confluent paths, with all their tables and views |
| `--minio` | The demo files in MinIO: Iceberg table data, the uploaded Spark job and CSVs, the Confluent folders, the dbt artifacts (needs `oc` and a login) |
| `--confluent` | Only the Confluent path: its two schemas, its MinIO folders, the Kafka and Flink containers, the Kafka volume `confluent-kafka-data` (topics) and the network `confluent-network` |
| `--warehouse` | `--schemas` and `--minio` together |
| `--all` | `--docker`, `--schemas`, `--minio` and `--confluent` |
| `--keep-images` | With `--docker`: remove no images |
| `--purge-base-images` | With `--docker`: also remove shared public images such as Postgres and Metabase |

Without a selection, `bin/demo reset` prints its help and does nothing. Without `-y` it asks you to confirm.

!!! warning "This deletes data"
    `bin/demo reset --schemas` drops these schemas and every table in them: `dbt_demo_raw`, `_bronze`, `_silver`, `_gold`, `spark_demo_bronze`, `_silver`, `_gold`, `spark_demo_cpdctl_raw`, `confluent_demo_silver`, `confluent_demo_gold`. The names come from your `.env`; nothing else is matched. The Metabase dashboards and users, the Airflow history and the OpenMetadata catalog are lost with `--docker`. After a reset, run [Quick start](quickstart.md) step 3 again.

## What stays

Reset does **not** remove:

* `.env`, the virtual environment `.venv`, the certificates in `certs/` and `watsonx_data/instance_details.json`.
* The DataStage schemas `datastage_demo_bronze_v2`, `datastage_demo_silver_v2` and `datastage_demo_gold_v2` and the DataStage flows. The cleanup script does not know them; drop them by hand if you want them gone.
* Objects in IBM Knowledge Catalog and Software Hub: the governance artifacts from `bin/demo governance`, and the project, connection, data source definition, metadata import and enrichment from `bin/demo ikc setup`. No command in this repository deletes them; remove them in the Software Hub interface.
* The reporting database `ibmas_reporting` on the cluster and the OpenShift route `ibm-lh-minio-route` that `bin/demo streaming` creates.
* An entry in `/etc/hosts` that the streaming script may have added (it uses `sudo` only for that).

## Start again

After a reset, refresh your credentials and rebuild the dbt path; your settings in `.env` ([Full .env example](configure.md#full-env-example)) are still there.

```bash
bin/demo setup
bin/demo dbt build
```

Official documentation of the products named on this page: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonxdata), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://docs.confluent.io/platform/current/overview.html), [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [IBM DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [Apache Airflow](https://airflow.apache.org/docs/), [Metabase](https://www.metabase.com/docs/latest/), [Marquez](https://marquezproject.github.io/marquez/), [OpenMetadata](https://docs.open-metadata.org/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [PostgreSQL](https://www.postgresql.org/docs/).

Next: [Quick start](quickstart.md) for the full sequence, or [Troubleshooting](troubleshooting.md).

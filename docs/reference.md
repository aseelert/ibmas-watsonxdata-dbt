# Services and ports

**Reference.** Where do I open the dashboard, and which port does [Airflow](https://airflow.apache.org/docs/) use? This page answers that. Everything optional in this workshop runs as a Docker service on your computer, started with one command, while [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) itself runs on your OpenShift cluster, not in Docker. Use it as a lookup after the [Quick start](quickstart.md); the port numbers come from the [full .env example](configure.md#full-env-example). You do not need Docker for [dbt](https://docs.getdbt.com/), [Spark](https://spark.apache.org/docs/latest/) or the [cpdctl](https://github.com/IBM/cpdctl) path, and nothing starts by itself.

All Docker services share one Compose project, `ibmas-watsonxdata-dbt`. You manage them with one command:

```bash
bin/demo docker start metabase      # one service: metabase, airflow, lineage, catalog or streaming
bin/demo docker start               # all five (heavy: plan for 16 GB of memory or more, not measured)
bin/demo docker status              # what is running
bin/demo docker stop                # stop all, keep the volumes
```

The older shortcuts `bin/demo metabase`, `bin/demo airflow` and `bin/demo lineage` still work as aliases. This site uses `bin/demo docker start` everywhere. `bin/demo catalog` starts the [OpenMetadata](https://docs.open-metadata.org/) containers and then runs the ingestion.

## The consoles

This table lists the web pages you open in a browser, who they are for, and the command that starts each one.

| Service | What it is for | Address | Port setting |
|---|---|---|---|
| [Metabase](https://www.metabase.com/docs/latest/) | Gold dashboard and ad-hoc questions (start: `bin/demo docker start metabase`) | <http://localhost:3000> | fixed in `02-metabase/compose.yaml` |
| Airflow | DAG schedule, runs and task logs (`bin/demo docker start airflow`) | <http://localhost:8082> | fixed in the root `docker-compose.yml` |
| [Kafbat UI](https://github.com/kafbat/kafka-ui) | [Kafka](https://docs.confluent.io/platform/current/overview.html) topics, consumers and messages (`bin/demo docker start streaming`) | <http://localhost:28080> | fixed in the streaming compose file |
| [Flink](https://nightlies.apache.org/flink/flink-docs-stable/) | Streaming jobs and checkpoints (`bin/demo docker start streaming`) | <http://localhost:28085> | fixed in the streaming compose file |
| [Marquez](https://marquezproject.github.io/marquez/) | Runtime lineage graph (`bin/demo docker start lineage`) | <http://localhost:3001> | fixed in the Marquez compose file |
| OpenMetadata | Catalog, dbt lineage, glossary (`bin/demo docker start catalog`) | <http://localhost:8585> | fixed in the OpenMetadata compose file |
| watsonx.data | [Iceberg](https://iceberg.apache.org/docs/latest/) catalog, [Presto](https://prestodb.github.io/docs/current/), Spark, [object storage](https://min.io/docs/minio/linux/index.html) | the Software Hub address of your cluster | `WXD_HOST`, `WXD_PORT` |

The lab logins are demo defaults, not secrets: Airflow `admin` / `admin`, and for Metabase the values `MB_SETUP_EMAIL` and `MB_SETUP_PASSWORD` in `.env.example`. Change them before you expose a service beyond your own computer.

## APIs and technical ports

These are for scripts and for debugging, not for a demo audience.

| Service | What it is for | Address | Port setting |
|---|---|---|---|
| Kafka | Producer and consumer bootstrap server | `localhost:29092` | fixed in the streaming compose file |
| [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html) | Avro schema API | <http://localhost:28081> | fixed |
| Flink SQL Gateway | SQL gateway API | <http://localhost:28083> | fixed |
| Iceberg REST catalog | Catalog used by Flink | <http://localhost:28181> | fixed |
| Marquez API and admin | [OpenLineage](https://openlineage.io/docs/) events and admin | <http://localhost:5010> and <http://localhost:5012> | `MARQUEZ_PORT` for the API |
| OpenMetadata API | Used by the ingestion | `http://localhost:8585/api` | fixed |
| OpenMetadata admin | Admin port of the server | `localhost:8586` | fixed |
| OpenMetadata ingestion | Its own Airflow; internal, not a business UI | <http://localhost:8080> | fixed |
| OpenMetadata MySQL and Elasticsearch | Published only for local troubleshooting | `3306`, `9200`, `9300` | fixed |

Marquez uses port 5010 because 5000 clashes with macOS AirPlay. No two ports in this repository clash. If you also run the [sibling repository](https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/), read [Running both demos](parallel-demos.md) first.

## What runs in each service

This table lists the containers behind each service and the file that defines them, for the moments when `bin/demo docker status` shows something you do not know.

| Service | Containers | Defined in |
|---|---|---|
| Metabase | `metabase-postgres`, `metabase`, `metabase-provision` (one-shot: admin user, Presto data source, 3 charts) | `02-metabase/compose.yaml` |
| Airflow | `airflow-postgres`, `airflow-init` (one-shot), `airflow-webserver`, `airflow-scheduler`, `airflow-dag-processor` | root `docker-compose.yml` |
| Streaming | 7 long-running containers (Kafka, Schema Registry, Kafbat, Iceberg REST, Flink jobmanager, taskmanager, SQL gateway) and 4 one-shot ones (`confluent-kafka-init`, `confluent-schema-prep`, `confluent-flink-runner`, `confluent-prep`) | `04-confluent-streaming/confluent/docker-compose.yml` |
| Marquez | `marquez-db`, `marquez-api`, `marquez-web` | `06-openlineage-marquez/openlineage-marquez/docker-compose.yml` |
| OpenMetadata | MySQL, Elasticsearch, a migration one-shot, the server, an ingestion container | `07-openmetadata/openmetadata/docker-compose.yml` |

The root `docker-compose.yml` includes the Metabase, Marquez, OpenMetadata and Confluent files and defines Airflow itself. The exact image versions are on [Image versions](demo/image-versions.md).

## Images you build once

Two services need a custom image: Airflow (it adds the dbt packages) and Flink (it adds the Kafka, Iceberg and S3 connector jars, about 200 MB from Maven Central).

```bash
bin/demo docker build
```

Not observed as fixed: in this version `bin/demo docker build` tags the Flink image `wxd-flink:1.20`, but the compose file uses `wxd-flink:2.3`. This does no harm, because `bin/demo streaming` builds `wxd-flink:2.3` itself when it is missing. See [Troubleshooting](troubleshooting.md#error-image-wxd-flink23-not-found).

## Where to go next

Back: [What IBM's packaged products add](demo/enterprise/overview.md)  
Next: [Scripts and automation](demo/scripts.md). To stop the services, see [Stop and clean up](cleanup.md).

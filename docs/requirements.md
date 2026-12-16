# What you need

This page lists everything you bring before you start: the cluster, the software on your computer and the hardware you should expect to use. This project does not install watsonx.data, so a running watsonx.data installation is the first thing to have. It takes about ten minutes to check, and every line says what needs it. Settings you can change later are in `.env`, described in [Configure](configure.md); the [Full .env example](configure.md#full-env-example) shows all of them.

## An existing watsonx.data (software edition)

The code supports **IBM watsonx.data software on IBM Software Hub / Cloud Pak for Data on OpenShift**. It does not support the SaaS or Developer editions: the scripts log in through the Software Hub API and use no cloud IAM path.

| You need | Why | Needed for |
|---|---|---|
| A watsonx.data instance with a running **Presto** engine, the Iceberg catalog `iceberg_data` and the MinIO bucket `iceberg-bucket` | Every path writes Iceberg tables there | everything |
| An OpenShift login that `oc` can use (the user and password are set once in `.env`) | `bin/demo setup` reads the connection details and the MinIO keys from the cluster | everything that uses `bin/demo setup`'s automatic mode |
| A Software Hub admin user whose password is in the OpenShift secret, allowed to create an API key | The API key is the Presto password | everything |
| The Presto connection details exported as JSON (`watsonx_data/instance_details.json`) | `bin/demo setup` derives the host, instance id and certificate from it | everything |
| A registered **Spark engine** | Runs the Spark path and the Spark Gold stage of the Confluent path | Spark, Confluent Gold |
| The `cpdctl` ingestion service | Native ingestion of the CSV files | cpdctl path |
| IBM Knowledge Catalog / watsonx.data intelligence and DataStage | Governance model and the DataStage flows | governance, DataStage |
| A Crunchy PostgreSQL operator on the cluster | Only for the optional reporting database | reporting copy |

The host must be able to reach the cluster routes (`*.apps.cluster.example.com` in the examples of this site), by VPN or by a hosts-file entry.

## Software on your computer

Install these on the machine where you run `bin/demo`. The last column says which paths need each one.

| Software | Version | Check with | Needed for |
|---|---|---|---|
| Python | 3.11 (the repo pins it in `.python-version`; 3.14 breaks dbt, according to `CLAUDE.md`) | `python3.11 --version` | everything |
| `pip` packages from `requirements.txt` | `dbt-core` 1.12 to below 2.0, `dbt-watsonx-presto` 0.1.2, `boto3`, `presto-python-client` 0.8.4, `confluent-kafka` and more | `pip install -r requirements.txt` | everything |
| `bash`, `curl`, `openssl`, `shasum` | any recent version | `bash --version` | `bin/demo` and the scripts |
| `oc` (OpenShift CLI) | version not pinned | `oc version --client` | `bin/demo setup`, MinIO port-forward, routes |
| `cpdctl` | version not pinned | `cpdctl version` | only `bin/demo ingest` |
| Docker with Compose v2 | the compose files use `include:` and profiles; the docs mention Docker Engine 24 or newer (not verified in code) | `docker compose version` | only the local UIs and the streaming stack |

`bin/demo dbt` and `bin/demo spark` talk straight to the cluster. They do **not** need Docker.

## Hardware

The code does not state any memory, CPU or disk size, so this page cannot give verified minimums. The only measured setup is the one in [Tested stack](#tested-stack). What the code does show:

* The root `docker-compose.yml` warns that starting all stacks at once is heavy.
* The Flink TaskManager is set to 16 slots and 3 GB of process memory; OpenMetadata starts with a 1 GB Java heap and also runs MySQL, Elasticsearch and its own Airflow.
* Older pages of this site recommend **16 GB of RAM or more** when you start all Docker services. That figure is a hint from the previous documentation, not verified in code.

For the dbt path alone (no Docker) a normal laptop is enough, because the work happens on the cluster. Start the Docker stacks one at a time and watch your memory.

Some Docker images are `linux/amd64` only (Marquez API and web); on Apple Silicon Docker runs them through emulation.

## Tested stack

This section is generated from `docs/stack.yml` and says exactly what the instructions were run on: the computer, the container runtime, the cluster platform and every image with its pinned tag. Compare it with your setup; the dbt run record (all models and tests passed with dbt 1.12.6 on 2026-10-15) comes from the author's earlier checkout.

<!-- tested-stack:start (written by scripts/stack-doc.py, do not edit by hand) -->
This is exactly what the instructions were run and checked on (tested 2026-12-16). If your setup differs, expect small differences.

### The computer

The container parts ran on this computer.

| | |
|---|---|
| Computer | MacBook Pro (Mac16,5) |
| Processor | Apple M4 Max, 14 (10 Performance and 4 Efficiency) |
| Memory | 36 GB |
| Operating system | macOS 26.6.2 (arm64) |

### Container runtime

The runtime, its version, and what it gave to the containers.

| | |
|---|---|
| Runtime | OrbStack |
| Docker engine | 29.8.2 |
| Docker Compose | 5.5.0 |
| Resources for containers | 14 CPUs and 16 GB memory available to containers |

### Platform the project does not start

These run outside the project; their version matters.

| Platform | Version | Role | Documentation |
|---|---|---|---|
| IBM Software Hub / Cloud Pak for Data on OpenShift | 5.3.x (the earlier run notes name wkc 5.3.23; exact release not pinned in code) | The platform that hosts watsonx.data, IBM Knowledge Catalog and DataStage. Not started by this repository. | [docs](https://www.ibm.com/docs/en/software-hub/5.3.x) |
| IBM watsonx.data (software edition) | version not pinned in code | Presto engine, Spark engine, Iceberg catalog iceberg_data and the MinIO bucket iceberg-bucket. | [docs](https://www.ibm.com/docs/en/watsonxdata) |

### Images that run

Every container image with the tag the project pins, read from the compose files.

| Service | Image | Tag | Defined in |
|---|---|---|---|
| `airflow-postgres` | `postgres` | `18.6` | `docker-compose.yml` |
| `metabase-postgres` | `postgres` | `18.6` | `02-metabase/compose.yaml` |
| `metabase` | `metabase/metabase` | `v0.64.2.5` | `02-metabase/compose.yaml` |
| `metabase-provision` | `python` | `3.12-slim` | `02-metabase/compose.yaml` |
| `confluent-kafka` | `confluentinc/cp-kafka` | `8.3.2` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-schema-registry` | `confluentinc/cp-schema-registry` | `8.3.2` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-kafbat-ui` | `ghcr.io/kafbat/kafka-ui` | `v1.5.0` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-iceberg-rest` | `apache/iceberg-rest-fixture@sha256` | `db8de90b5b7693d4ac334c336f91d9bbe320d7b19f4f514d26de84cdfbcbfe8d` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-flink-jobmanager` | `wxd-flink` | `2.3` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-flink-taskmanager` | `wxd-flink` | `2.3` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-flink-sql-gateway` | `wxd-flink` | `2.3` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-kafka-init` | `confluentinc/cp-kafka` | `8.3.2` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-schema-prep` | `python` | `3.12-slim` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-flink-runner` | `wxd-flink` | `2.3` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `confluent-prep` | `python` | `3.12-slim` | `04-confluent-streaming/confluent/docker-compose.yml` |
| `marquez-db` | `postgres` | `18.6` | `06-openlineage-marquez/openlineage-marquez/docker-compose.yml` |
| `marquez-api` | `marquezproject/marquez` | `0.51.1` | `06-openlineage-marquez/openlineage-marquez/docker-compose.yml` |
| `marquez-web` | `marquezproject/marquez-web` | `0.51.1` | `06-openlineage-marquez/openlineage-marquez/docker-compose.yml` |
| `mysql` | `docker.getcollate.io/openmetadata/db` | `2.0.5` | `07-openmetadata/openmetadata/docker-compose.yml` |
| `elasticsearch` | `docker.elastic.co/elasticsearch/elasticsearch` | `9.3.0` | `07-openmetadata/openmetadata/docker-compose.yml` |
| `execute-migrate-all` | `docker.getcollate.io/openmetadata/server` | `2.0.5` | `07-openmetadata/openmetadata/docker-compose.yml` |
| `openmetadata-server` | `docker.getcollate.io/openmetadata/server` | `2.0.5` | `07-openmetadata/openmetadata/docker-compose.yml` |
| `ingestion` | `docker.getcollate.io/openmetadata/ingestion` | `2.0.5` | `07-openmetadata/openmetadata/docker-compose.yml` |

### Tools and libraries

The pinned versions of the tools that run on the host.

| Tool | Version | Defined in |
|---|---|---|
| dbt-core | `>=1.12` | `requirements.txt` |
| dbt-watsonx-presto | `==0.1.2` | `requirements.txt` |
| boto3 | `>=1.34` | `requirements.txt` |
| presto-python-client | `==0.8.4` | `requirements.txt` |
| python-dotenv | `>=1.0` | `requirements.txt` |
| requests | `>=2.31` | `requirements.txt` |
| mkdocs | `>=1.6` | `requirements.txt` |
| mkdocs-material | `>=9.5` | `requirements.txt` |
| confluent-kafka | `>=2.16` | `requirements.txt` |
| fastavro | `>=1.13` | `requirements.txt` |
| httpx | `>=0.26` | `requirements.txt` |
| psycopg2-binary | `>=2.9` | `requirements.txt` |
| openlineage-dbt | `>=1.54` | `requirements.txt` |
| dbnd | `>=1.0` | `requirements.txt` |
| uv | `>=0.11` | `requirements.txt` |
| ibm-watsonxdata-dl-retrieval-mcp-server | `>=0.2.9` | `requirements.txt` |
| dbt-core | `>=1.8` | `05-airflow/airflow/requirements.txt` |
| dbt-watsonx-presto | `==0.1.2` | `05-airflow/airflow/requirements.txt` |
| apache-airflow-providers-http | `>=4.10.0` | `05-airflow/airflow/requirements.txt` |
| requests | `>=2.31` | `05-airflow/airflow/requirements.txt` |
| python-dotenv | `>=1.0` | `05-airflow/airflow/requirements.txt` |
| boto3 | `>=1.34` | `05-airflow/airflow/requirements.txt` |
| presto-python-client | `==0.8.4` | `05-airflow/airflow/requirements.txt` |
| Python | 3.11 (.python-version) | stated by the author |
| cpdctl | not pinned (only for bin/demo ingest) | stated by the author |
| oc (OpenShift CLI) | not pinned | stated by the author |
| Flink image | wxd-flink:2.3 built from flink:2.3.0-scala_2.12 | stated by the author |
| Airflow image | apache/airflow 3.3.2, built locally from 05-airflow/airflow/Dockerfile (docker-compose.yml build) | stated by the author |
<!-- tested-stack:end -->

Not tested for this rebuild of the docs: nothing was started against the cluster; the commands shown here come from `bin/demo` and the scripts as committed.

## Ports on your computer

The Docker UIs listen on these local ports once you start them. Nothing is open before that.

| Service | URL | Start with |
|---|---|---|
| Metabase | <http://localhost:3000> | `bin/demo docker start metabase` |
| Airflow | <http://localhost:8082> | `bin/demo docker start airflow` |
| Marquez web (API 5010, admin 5012) | <http://localhost:3001> | `bin/demo docker start lineage` |
| OpenMetadata (admin 8586, ingestion Airflow 8080) | <http://localhost:8585> | `bin/demo docker start catalog` |
| Kafbat (Kafka UI) | <http://localhost:28080> | `bin/demo docker start streaming` |
| Flink UI | <http://localhost:28085> | `bin/demo docker start streaming` |

Technical ports (Kafka 29092, Schema Registry 28081, Flink SQL Gateway 28083, Iceberg REST 28181, MySQL 3306, Elasticsearch 9200 and 9300) are listed in [Reference](reference.md).

Official documentation of the products named on this page: [Presto](https://prestodb.github.io/docs/current/), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [dbt-watsonx-presto](https://docs.getdbt.com/docs/core/connect-data-platform/watsonx-presto-setup), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://docs.confluent.io/platform/current/overview.html), [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [Kafbat UI](https://github.com/kafbat/kafka-ui), [IBM DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [Apache Airflow](https://airflow.apache.org/docs/), [Metabase](https://www.metabase.com/docs/latest/), [Marquez](https://marquezproject.github.io/marquez/), [OpenMetadata](https://docs.open-metadata.org/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [PostgreSQL](https://www.postgresql.org/docs/).

Next: [Quick start](quickstart.md). To change a default, see [Configure](configure.md).

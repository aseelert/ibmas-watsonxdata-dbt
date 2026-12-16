# Image versions

**Reference.** Which exact version of every Docker image and library does the workshop use, and when was each tag published? This page answers that, so you can tell what to check when something moves. It was last verified on 2026-10-15. The ports and consoles are on [Services and ports](../reference.md).

Every Docker image in this demo is **pinned to an exact version** — no `latest`
tags — so you always know what is running. This page was last verified on
**2026-10-15**. The date column is when that exact tag was published (or last
rebuilt) on its registry, so you can see at a glance that nothing here is old
or abandoned.

| Component | Version | Published | Where it is pinned |
|---|---|---|---|
| [Kafka](https://docs.confluent.io/platform/current/overview.html) (Confluent `cp-kafka`) | 8.3.2 | 2026-09-16 | `04-confluent-streaming/confluent/docker-compose.yml` |
| [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html) (`cp-schema-registry`) | 8.3.2 | 2026-09-16 | same |
| [Flink](https://nightlies.apache.org/flink/flink-docs-stable/) (base image `flink`, `2.3.0-scala_2.12`) | 2.3.0 | 2026-10-02 | `.../flink/Dockerfile` (built as `wxd-flink:2.3`) |
| [Iceberg](https://iceberg.apache.org/docs/latest/) Flink runtime + AWS bundle | 1.12.0 | 2026-09-25 | `.../flink/Dockerfile` (`ICEBERG_VER`) |
| Flink Kafka SQL connector | 5.0.0-2.2 | 2026-05-12 | `.../flink/Dockerfile` |
| Flink Avro / Schema Registry format | 2.3.0 | 2026-06 | `.../flink/Dockerfile` |
| Iceberg REST catalog (`apache/iceberg-rest-fixture`) | digest `sha256:db8de90b…`, built from Iceberg `main` commit `b0df3ca` | 2026-04-29 | `.../docker-compose.yml` |
| [Kafbat UI](https://github.com/kafbat/kafka-ui) | v1.5.0 | 2026-04-20 | `.../docker-compose.yml` |
| [OpenMetadata](https://docs.open-metadata.org/) (server, db, ingestion) | 2.0.5 | 2026-10-08 / 10-09 | `07-openmetadata/openmetadata/docker-compose.yml` |
| `openmetadata-ingestion` (pip) | 2.0.5 (build 0) | 2026-10-08 | `07-openmetadata/openmetadata/ingestion/run-ingestion.sh` |
| Elasticsearch (for OpenMetadata) | 9.3.0 | — | same compose file |
| [Airflow](https://airflow.apache.org/docs/) | 3.3.2 | 2026-09-17 | `05-airflow/airflow/Dockerfile` |
| [Metabase](https://www.metabase.com/docs/latest/) | v0.64.2 (patch 5) | 2026-10-15 | `02-metabase/compose.yaml` |
| [PostgreSQL](https://www.postgresql.org/docs/) | 18.6 | 2026 | root, Metabase and [Marquez](https://marquezproject.github.io/marquez/) compose files |
| Marquez and Marquez web | 0.51.1 | 2025-03-27 | `06-openlineage-marquez/openlineage-marquez/docker-compose.yml` |

## Notes

- **Flink 2.3.0 runs the Iceberg 1.12.0 and Kafka connector builds made for
  Flink 2.2**, because no 2.3 builds existed when the images were pinned. The full Kafka → Flink → Iceberg
  silver pipeline and the [Spark](https://spark.apache.org/docs/latest/) gold step were verified end to end (2026-10-15, from the repository notes, not re-run for this page).
- **The Iceberg REST fixture has no versioned tag after 1.10.1.** Its `latest`
  tag is a build of Iceberg's `main` branch, so it is pinned by image digest to
  stay reproducible.
- **Marquez 0.51.1 is the newest Marquez release, but it is about 18 months
  old.** The project is slow-moving; check
  [github.com/MarquezProject/marquez](https://github.com/MarquezProject/marquez)
  before relying on it for a new customer demo.
- **PostgreSQL 18 mounts its volume at `/var/lib/postgresql`** (not
  `/var/lib/postgresql/data` as in 16 and earlier). Old volumes from earlier
  versions cannot be reused — start from empty volumes.
- **Elasticsearch stays on 9.3.0**, the version the OpenMetadata 2.0.5
  upstream compose file ships with.
- **Airflow 3.4 is still a beta**, so the demo uses the latest stable 3.3.2.
- **The [MinIO](https://min.io/docs/minio/linux/index.html) Route stays HTTPS-only.** The Iceberg REST and Flink containers
  trust the cluster's ingress CA through a Java truststore that
  `04-confluent-streaming/confluent/scripts/build_truststore.sh` builds
  automatically on every `bin/demo docker start` / `bin/demo streaming`.

## Where to go next

Back: [Scripts and automation](scripts.md)  
Next: [Naming conventions](naming.md)

# Delivery-path decision

**Step 3 of 12: Choose how to build it.** The same Gold tables can be built in several ways, and none of them is the one right way. This page puts the five options side by side ([dbt](https://docs.getdbt.com/) with [Presto](https://prestodb.io/docs/current/), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Kafka](https://kafka.apache.org/documentation/) with [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) and `cpdctl`) and gives you a simple rule for choosing. You leave with a path in mind for the next steps.

Start with one business contract, then select the execution model that fits the
workload. The paths below are alternatives, not a mandatory chain.

| Path | Best fit | How it runs in this workshop | Gold contract |
| --- | --- | --- | --- |
| dbt + [Presto](https://prestodb.github.io/docs/current/) | SQL-first analytics engineering | dbt seeds fixtures and submits compiled SQL to Presto | Reference implementation |
| Managed Spark | Distributed batch, code libraries, or ML-adjacent processing | Python application is staged in [object storage](https://min.io/docs/minio/linux/index.html), then submitted to the [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) Spark API | Not compared by `bin/demo validate` (same target schema design) |
| [Kafka](https://docs.confluent.io/platform/current/overview.html) + Flink | Continuous events and stream state | Producers write Avro events; [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html) and self-managed Flink SQL build Silver; Spark or DataStage builds Gold | Reconciled to dbt |
| DataStage | Managed, visual enterprise integration | Optional enterprise implementation of the same source/target contract | Reconciled to dbt |
| [cpdctl](https://github.com/IBM/cpdctl) native ingestion | Proving out the platform's own connector-based load mechanism, independent of any transformation choice | `cpdctl` submits native watsonx.data ingestion jobs for the same 4 CSVs (`bin/demo ingest`) | None — raw only by design; see [Ingest to Bronze](ingestion.md#a-path-that-stops-at-raw-on-purpose-cpdctl-native-ingestion) |

## Decision rule

Choose dbt when the transformation is governed primarily as warehouse-style
SQL. Choose Spark when a submitted distributed application is the better
engineering model. Choose Kafka and Flink when records arrive continuously and
stateful stream processing is required. Choose DataStage when managed
connectors, operational integration, and a visual delivery experience are more
important than composing individual open-source services.

The output format remains [Iceberg](https://iceberg.apache.org/docs/latest/). Interoperability still requires compatible
catalog configuration, warehouse paths, credentials, and engine support; it is
not automatic simply because all tools mention Iceberg.

## Where to go next

Back: [Bring it in](ingestion.md)  
Next: [Transform it with dbt](dbt.md)

# Ingest to Bronze

**Step 2 of 12: Bring it in.** Before anything can be cleaned, the data has to arrive. This step shows the two ways the workshop gets the four CSV files into the lakehouse: `dbt seed`, which is a teaching shortcut, and a [native ingestion](https://github.com/IBM/cpdctl) job with `cpdctl`, which loads the raw tables and stops there. You leave knowing the difference between loading and transforming, and which schemas hold the raw data. You need a running project from the [Quick start](../quickstart.md).

## Baseline source path

The baseline starts with four CSV fixtures under `01-dbt/seeds/`. `dbt seed`
loads them into the raw [Iceberg](https://iceberg.apache.org/docs/latest/) schema through [Presto](https://prestodb.github.io/docs/current/). Bronze models then copy
the rows and add four audit columns (ingestion metadata), without casting any type. This is suitable for a controlled demo
fixture; it is not a claim that [dbt](https://docs.getdbt.com/) is a general-purpose source-ingestion
platform.

--8<-- "docs/snippets/ingest-dbt-seed.html"

This is deliberately the *shortest* diagram in the workshop: `dbt seed` is a
teaching fixture, not a source-ingestion mechanism, and its only job is to
hand a durable Raw table to the Bronze model. For what the platform's own
native ingestion path looks like when it is the real subject rather than a
setup step, see the next section.

## A path that stops at Raw on purpose: cpdctl native ingestion

This repository has one more path, next to dbt ([dbt.md](dbt.md)), [Spark](https://spark.apache.org/docs/latest/)
([spark.md](spark.md)), and [Confluent](https://docs.confluent.io/platform/current/overview.html) ([streaming.md](streaming.md)):
[`scripts/04_ingest_with_cpdctl.py`](https://github.com/aseelert/ibmas-watsonxdata-dbt/blob/main/scripts/04_ingest_with_cpdctl.py),
run through `bin/demo ingest`. It uses `cpdctl`, IBM Cloud Pak for Data's own
CLI, to submit the same four seed CSVs as native [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) ingestion jobs —
the platform's own connector-based load mechanism, not a SQL `INSERT` or a
Spark job you authored.

--8<-- "docs/snippets/ingest-cpdctl.html"

This is the other side of the same distinction the table above draws: cpdctl
lands data and nothing more — there is no Bronze model, no Silver model, no
Gold mart, and it is intentionally excluded from `reconcile_gold.py` /
`bin/demo validate`, because it produces no Gold contract to reconcile.
Compare that to dbt seed, above, which is also "just ingestion" but exists
purely to feed a transformation pipeline one step later. The two diagrams look
almost identical up to the Raw table; what happens after Raw is the entire
point of this page.

`bin/demo ingest` does not upload the CSV files itself. Run `bin/demo spark` once (or `python3 scripts/03a_upload_spark_assets.py`) first, so the files are in [MinIO](https://min.io/docs/minio/linux/index.html).

```bash
bin/demo ingest --wait   # submits + polls all four jobs to a terminal state
```

## Loading is not transformation

The distinction matters when presenting the demo. A load moves source-shaped
records to a durable, queryable boundary. A transformation applies business or
technical rules to that boundary. `dbt seed` is used here because the fixture
is versioned alongside the models and gives every participant a deterministic
starting point. The Bronze models then make the first controlled changes under
version control.

| Question | Ingestion answer | Transformation answer |
| --- | --- | --- |
| What arrived? | Source file, arrival time, batch/event identity, schema version | Not applicable yet |
| Is it usable? | It is safely landed and recoverable | Types, keys, records, and joins are validated |
| Who owns the logic? | Source/integration owner | Data-product or analytics owner |
| Workshop example | `dbt seed` for the CSV fixture | dbt Bronze, Silver, and Gold models |

For an operational source, retain the original input or an immutable copy and
capture the load metadata before applying any business cleaning. It provides
the evidence needed to replay a batch, isolate a schema change, and explain a
downstream result.

## Production choice

For operational ingestion, select a mechanism based on source and latency:

| Need | Open-source composition | IBM enterprise option |
| --- | --- | --- |
| Scheduled files and databases | Custom jobs, connectors, orchestration | [DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) / watsonx.data Integration connectors and jobs |
| Continuous events | Kafka, [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [Flink](https://nightlies.apache.org/flink/flink-docs-stable/) | Managed integration pattern where entitled |
| Audit and recovery | Object-store conventions plus service-specific controls | Platform governance and operational controls where licensed |

Regardless of tooling, record source identity, arrival time, batch or event
identifier, and schema version before business transformation. Those fields
make Bronze an auditable boundary rather than a second Raw area.

In an IBM platform discussion, DataStage and watsonx.data integration are
appropriate options when the delivery model needs governed connectors,
graphical development, managed schedules, or enterprise operating controls.
Their availability depends on the installed services and entitlement; this
workshop does not represent them as included in every watsonx.data deployment.

## Where to go next

Back: [The data and the medallion idea](foundations.md)  
Next: [Choose how to build it](delivery-options.md)

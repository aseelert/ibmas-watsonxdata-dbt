# Orchestrate with Airflow

**Step 8 of 12: Orchestrate it with Airflow.** A pipeline that someone must start by hand is a demo, not a process. [Apache Airflow](https://airflow.apache.org/docs/) starts the [dbt](https://docs.getdbt.com/) and the [Spark](https://spark.apache.org/docs/latest/) build on a schedule and keeps a history of every run. You finish knowing the two DAGs, how to open them, and why the transformation logic stays in dbt and Spark.

Airflow schedules and observes work; it does not replace dbt, Spark, [Kafka](https://docs.confluent.io/platform/current/overview.html), or
[Flink](https://nightlies.apache.org/flink/flink-docs-stable/). In this demo it makes the sequence, retry policy, execution ownership,
and operational evidence visible.

![Airflow DAGs](../assets/images/screenshots/airflow-dags.png)

## What a DAG adds

| Concern | Transformation engine | Airflow orchestration |
| --- | --- | --- |
| SQL build | dbt + [Presto](https://prestodb.github.io/docs/current/) | Triggers and records the task |
| Spark application | [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) Spark | Submits/polls the task in a delivery sequence |
| Dependencies | Model DAG / application code | Cross-system schedules and task ordering |
| Failure handling | Engine-specific error | Retries, alerts, and run history |

Use orchestration when the demo needs to show a repeatable operating sequence
rather than a presenter manually starting each component. Keep the workflow
small: a baseline load/build/test/validate sequence is clearer than one giant
DAG that tries to hide every alternative path.

Airflow schedules and observes work; it should not become the home of business
transformation logic. This workshop includes dbt and Spark DAGs that call the
same public execution paths described elsewhere.

```bash
bin/demo docker start airflow
```

![Airflow DAGs](../assets/images/screenshots/airflow-dags.png)

Use the DAG graph to discuss dependencies, retries, schedules, and operational
ownership. Keep dbt model dependencies in dbt and Spark transformation logic in
the submitted application. Airflow operational events can complement runtime
lineage, but they do not replace data-level lineage.

Official documentation of the products named on this page: [Metabase](https://www.metabase.com/docs/latest/).

## Where to go next

Back: [Serve it in Metabase](metabase.md)  
Next: [Check that the paths agree](operations.md)

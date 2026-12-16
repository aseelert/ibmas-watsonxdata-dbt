# Validate and reconcile

**Step 9 of 12: Check that the paths agree.** Three ways of building the same Gold tables can still produce three different numbers. This step compares them with one command, `bin/demo validate`, and says what a pass and a failure mean. You finish able to prove that the paths agree. Build at least two paths first.

Validation is the point at which a “multi-tool architecture” becomes a
credible demo. Every path can be technically successful and still produce a
different business number. The reference path, expected Gold grain, and
comparison checks make drift visible.

--8<-- "docs/snippets/ops-reconcile.html"

Validation is the proof that the alternatives implement one business contract.

| Stage | Check | Expected result |
| --- | --- | --- |
| Environment | `bin/demo dbt debug` | [Presto](https://prestodb.github.io/docs/current/) connection succeeds |
| [dbt](https://docs.getdbt.com/) baseline | `bin/demo dbt build` | Models and tests pass |
| [Spark](https://spark.apache.org/docs/latest/) alternative | Application status plus `--paths dbt,spark` reconciliation | Gold has zero differences |
| Event alternative | [Flink](https://nightlies.apache.org/flink/flink-docs-stable/) jobs running plus `--paths dbt,confluent` reconciliation | Gold has zero differences |
| Documentation | `mkdocs build --strict` | Site builds without warnings treated as errors |

```bash
bin/demo validate
docker compose config -q
```

Use `bin/demo reset --all --dry-run` before cleanup. Each component can start from
its own Compose file; the root Compose file is the optional all-in-one entry
point.

Official documentation of the products named on this page: [Apache Airflow](https://airflow.apache.org/docs/).

## Where to go next

Back: [Orchestrate it with Airflow](airflow.md)  
Next: [Trace it with lineage](lineage.md)

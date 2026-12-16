# Serve Gold in Metabase

**Step 7 of 12: Serve it in Metabase.** Tables are not the end of the story: somebody has to look at the numbers. [Metabase](https://www.metabase.com/docs/latest/) is the dashboard tool of the workshop, and it reads only the Gold tables. You finish with a dashboard open and one clear rule: the dashboard consumes the numbers, it does not define them. Build at least one path first, for example [dbt](dbt.md).

Metabase is the business-consumption layer in this demo. It should point to
Gold marts, not to Raw or Silver tables: a dashboard becomes trustworthy when
its grain, metrics, and ownership are explicit upstream.

![Metabase dashboard home](../assets/images/screenshots/metabase-home.png)

## What the audience should see

1. The dashboard reads a Presto-accessible Gold relation.
2. A metric such as daily revenue has one declared transformation path.
3. A user can drill into the documented Gold data product without rebuilding
   joins in every chart.
4. The same Gold contract can be validated independently with SQL.

Metabase is intentionally interchangeable with Cognos, Power BI, watsonx BI,
or another compatible BI tool. The workshop is about the open table and the
business contract, not about making a particular dashboard product the data
platform.

Metabase is the primary business-facing UI in this workshop. It connects to the
same [Presto](https://prestodb.github.io/docs/current/) catalog and provisions example queries over the Gold marts. Show it
after the [dbt](https://docs.getdbt.com/) baseline to anchor the technical work in a business outcome.

```bash
bin/demo docker start metabase
```

![Metabase home](../assets/images/screenshots/metabase-home.png)

The dashboard is a consumer of Gold. It does not define the metric logic, run
the transformation, or replace catalog governance. Those responsibilities stay
with the transformation contract and governance tooling.

Official documentation of the products named on this page: [Apache Kafka](https://docs.confluent.io/platform/current/overview.html), [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [Apache Airflow](https://airflow.apache.org/docs/).

## Where to go next

Back: [Transform it with Kafka and Flink](streaming.md)  
Next: [Orchestrate it with Airflow](airflow.md)

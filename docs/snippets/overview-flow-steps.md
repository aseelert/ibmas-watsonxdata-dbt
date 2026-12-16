| Box | What happens | Read more |
|---|---|---|
| **4 CSV files** | The four retail files (customers, products, orders, order items) in the repository. Every path starts from these. | [Step 1: The data](demo/foundations.md) |
| **dbt_demo_raw** | dbt seed loads the four CSV files into Iceberg tables. This is the only path with a raw schema that others use. | [Quick start, step 3](quickstart.md#3-start-the-dbt-path) |
| **MinIO spark_demo/raw** | The Spark path uploads the four CSV files to the MinIO bucket first; the Spark job reads them from there, not the dbt raw tables. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **Kafka topics** | A producer script sends the CSV rows as Avro messages into Kafka topics. There is no raw schema in watsonx.data for this path. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **spark_demo_cpdctl_raw** | watsonx.data native ingestion loads the CSV files from MinIO into raw tables. Nothing reads them afterwards. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **dbt_demo_bronze** | dbt models copy the raw rows and add audit columns. | [Quick start, step 3](quickstart.md#3-start-the-dbt-path) |
| **spark_demo_bronze** | The Spark job writes the bronze tables. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **datastage_demo_bronze_v2** | A DataStage flow reads dbt_demo_raw (so run dbt seed first) and writes bronze. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **dbt_demo_silver** | dbt models clean the rows and join them into one sales table. | [Quick start, step 3](quickstart.md#3-start-the-dbt-path) |
| **spark_demo_silver** | The Spark job writes the silver tables. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **confluent_demo_silver** | Flink SQL cleans the topics and writes Silver Iceberg tables; there is no bronze schema. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **datastage_demo_silver_v2** | Two DataStage flows clean and join the data into silver. | [Quick start, step 5](quickstart.md#5-add-the-other-paths-optional) |
| **dbt_demo_gold** | Daily sales (a table), category performance and customer 360 (views). The project's 34 dbt tests cover bronze, silver and gold. | [Check 2: dbt tests](verify.md#2-the-dbt-tests) |
| **spark_demo_gold** | One Gold table from Spark; the other two marts are Presto views created after the job finishes. | [Check 5: reconcile](verify.md#5-the-paths-agree-reconcile-the-gold-marts) |
| **confluent_demo_gold** | A Spark job (default) or a DataStage flow builds the Gold marts from the Silver tables. | [Check 5: reconcile](verify.md#5-the-paths-agree-reconcile-the-gold-marts) |
| **datastage_demo_gold_v2** | Two DataStage flows build the Gold marts. Not part of bin/demo validate. | [Choose how to build it](demo/delivery-options.md) |
| **Metabase** | One chart per path (dbt, Spark, Confluent) reads the daily sales table straight from watsonx.data through Presto. | [Quick start, step 4](quickstart.md#4-add-the-dashboard) |

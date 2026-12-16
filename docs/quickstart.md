# Quick start

You will have a real retail lakehouse running, in an hour or so (an estimate): four small CSV files go in, and three business tables come out, built by dbt on your watsonx.data and checked by 34 tests. After that you can add a dashboard and the other paths, one at a time, whenever you are curious. Every command goes through `bin/demo`, the one entry point of this repository, and every step says what you should see. You need the cluster and tools from [What you need](requirements.md); when you are done, [Check that it works](verify.md) shows what the results look like, and [Configure](configure.md) is there if you want to change schemas, ports or object names.

## 1. Get the code

Clone the repository, create the Python 3.11 virtual environment and install the packages. Everything else happens from the repository folder.

```bash
git clone https://github.com/aseelert/ibmas-watsonxdata-dbt.git
cd ibmas-watsonxdata-dbt
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

You now have a Python 3.11 virtual environment with dbt and the helper libraries. Activate it again (`source .venv/bin/activate`) in every new terminal.

## 2. Edit .env: set the required values

Copy the example file once. Your copy is ignored by git, so your values never end up in the repository.

```bash
cp .env.example .env
```

<!-- options-required:start (written by scripts/options-doc.py, do not edit by hand) -->
Open `.env` and set the values below. **Every other setting has a default** and can stay as it is.

| Setting | Required? | Example | What to put there |
|---|---|---|---|
| `WXD_OC_PASSWORD` | **required** | `<your kubeadmin password>` | The one value `bin/demo setup` cannot discover (the kubeadmin password is stored hashed on the cluster). It is used for `oc login`. |
| `WXD_SPARK_DRY_RUN` | recommended | `true` | Trap: this ships as true. With it, `bin/demo spark` and `bin/demo streaming --gold` (spark engine) print the payload and exit; nothing is submitted and no schema is filled. Set it to false before you expect results. |

The complete file with every setting, its default and what it changes: [Full `.env` example](configure.md#full-env-example).
<!-- options-required:end -->

Two things are yours to provide, because `bin/demo setup` cannot find them on its own: `WXD_OC_PASSWORD` (the OpenShift password of the cluster) and the Presto connection details exported from the watsonx.data UI as `watsonx_data/instance_details.json`. Everything else is derived in the next step. Never commit `.env`, the certificates or the connection JSON; the complete file is in the [Full .env example](configure.md#full-env-example).

!!! warning "Spark does not submit by default"
    `.env.example` ships `WXD_SPARK_DRY_RUN=true`. With it, `bin/demo spark` and the Spark Gold stage of the Confluent path only print what they would submit. Set it to `false` before you use the Spark path.

The few settings you might change:

| Setting | Shipped default | When to change it |
|---|---|---|
| `WXD_SCHEMA` | `dbt_demo` | You want other schema names (the layers become `<name>_raw`, `_bronze`, `_silver`, `_gold`) |
| `WXD_SPARK_DRY_RUN` | `true` | Set to `false` to really submit Spark jobs |
| `CONFLUENT_GOLD_ENGINE` | `spark` | You want `datastage` as the Confluent Gold engine |

All of them are in [Configure](configure.md#every-option-by-topic).

## 3. Start the dbt path

First let the setup fill in the rest of `.env` and check it, then build. `bin/demo setup` logs in to OpenShift, writes the host, instance id, engine ids, MinIO keys and the certificate `certs/watsonxdata-ca.pem`, and creates the API key. Run it again at the start of every session, because the Spark bearer token lives about 12 hours. `bin/demo doctor` only reads and prints a warning with the fix for each problem.

```bash
bin/demo setup
bin/demo doctor
```

Then the dbt path:

```bash
bin/demo dbt debug
bin/demo dbt seed
bin/demo dbt build
bin/demo query
```

`debug` checks the connection. `seed` loads the four CSV files into `dbt_demo_raw`. `build` creates bronze, silver and gold in `dbt_demo_bronze`, `dbt_demo_silver` and `dbt_demo_gold` and runs the 34 tests in dependency order. `query` prints the three Gold marts. Do not call bare `dbt`: `bin/demo dbt` loads your `.env`.

```text
Done. PASS=... WARN=0 ERROR=0 SKIP=0 TOTAL=...
```

This is the shape of a healthy `dbt build` summary; the exact counts are not verified here.

## 4. Add the dashboard

Metabase shows the Gold tables of the paths as charts. It needs Docker.

```bash
bin/demo docker start metabase
```

The first start pulls the images. Open <http://localhost:3000>. The container `metabase-provision` creates the admin user, the watsonx.data data source and the dashboard `watsonx.data Medallion Demo` for you. The lab login values are `MB_SETUP_EMAIL` and `MB_SETUP_PASSWORD` in `.env.example` (lab defaults, change them for anything shared).

## 5. Add the other paths (optional)

Each path is independent. Pick what you want to compare.

=== "Spark"

    Set `WXD_SPARK_DRY_RUN=false` in `.env`, then:

    ```bash
    bin/demo spark
    ```

    It uploads the job and the CSVs to MinIO, submits to the Spark engine, waits for it to finish and creates the Gold views.

=== "Confluent (Kafka and Flink)"

    Needs Docker. Set `WXD_SPARK_DRY_RUN=false` first if you want the default Spark Gold stage.

    ```bash
    bin/demo streaming
    bin/demo streaming --silver
    bin/demo streaming --gold --engine spark
    ```

    The first command builds the Flink image, exposes MinIO over HTTPS, starts seven containers and writes the 1,704 rows into Kafka. The second builds Silver, the third Gold.

=== "cpdctl"

    Needs the `cpdctl` binary. The CSV files must already be in MinIO, which `bin/demo spark` does as its first step.

    ```bash
    bin/demo ingest --wait
    ```

    Raw tables only, in `spark_demo_cpdctl_raw`.

=== "DataStage"

    Not part of `bin/demo`. It reads `dbt_demo_raw`, so step 3 must have run. It needs IBM Knowledge Catalog with DataStage, plus a CPD project and a Presto connection. The script looks both up by name (`WXD_CPD_PROJECT`, `WXD_CPD_CONNECTION`) and stops with a hint if it cannot find them, so create them first:

    ```bash
    bin/demo ikc setup
    python scripts/datastage/create_medallion_flows_v2.py --create --run
    ```

    The second command builds five flows, posts them to the project and runs them in order. Before each flow it drops and recreates that flow's target tables. `bin/demo ikc setup` is explained on [Catalog and governance](demo/catalog-governance.md#project-connection-import-and-enrichment-bin-demo-ikc). The object names are in [Configure](configure.md).

Then compare the paths:

```bash
bin/demo validate
```

## What now?

You have the dbt path and, if you chose them, the other paths. These are the usual next steps.

* Open the web pages and check the results: [Check that it works](verify.md).
* Change schemas, ports or object names: [Configure](configure.md).
* Run this demo next to the manufacturing demo: [Running both demos](parallel-demos.md).
* Something failed: [Troubleshooting](troubleshooting.md).

Official documentation of the products named on this page: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonxdata), [Presto](https://prestodb.github.io/docs/current/), [Apache Spark](https://spark.apache.org/docs/latest/), [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://docs.confluent.io/platform/current/overview.html), [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/), [IBM DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x), [Metabase](https://www.metabase.com/docs/latest/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x).

Next: [Check that it works](verify.md).

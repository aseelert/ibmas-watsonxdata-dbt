# Catalog, quality, and governance

**Step 11 of 12: Catalog and govern it.** A map of the data is not enough; people also need names, owners and rules. [OpenMetadata](https://docs.open-metadata.org/) is the open-source catalog of the workshop. `bin/demo governance` builds a governance model (terms, classes, categories) in IBM Knowledge Catalog, and `bin/demo ikc` creates the project, connection, metadata import and enrichment around it. You finish able to start the catalog and to fix the case where the screens stay empty.

Cataloging adds context that runtime lineage alone cannot provide: ownership,
definitions, classifications, stewardship workflows, and evidence of quality.

```bash
bin/demo docker start catalog   # starts the containers
bin/demo catalog                # starts them if needed, then runs the ingestion
```

## Open-source catalog demonstration

OpenMetadata ingests the [dbt](https://docs.getdbt.com/) artifacts and table metadata from this workshop.
It exposes technical assets, dbt lineage, and governance enrichment in one UI.
The catalog workflow is deliberately separate from the data transformation
workflow.

![OpenMetadata lineage](../assets/images/screenshots/openmetadata-lineage.png)

## The governance model: what `bin/demo governance` creates

Besides the open-source catalog, the repository builds a small governance model in IBM Knowledge Catalog from the files in `08-governance/governance/ikc/`: 15 business terms, 15 data classes, 2 classifications, 6 categories and 1 masking rule. Run `bin/demo governance --dry-run` first, then `bin/demo governance`, and check the result with `bin/demo governance --verify-only`. The verify step reads the artifacts directly (`published(api)`) and warns when the search index of the cluster shows fewer.

If the screens stay empty although the check says published, the cluster's search index needs a re-index, which is a cluster action; see [Troubleshooting](../troubleshooting.md#governance-import-succeeds-but-the-ui-shows-0-artifacts). The script ends with a step that lets all users view the categories it created; categories from a CSV import have only an owner, so without that step other users see none.

## Project, connection, import and enrichment: `bin/demo ikc`

The governance model above is only the vocabulary. To point IBM Knowledge Catalog at your Gold tables, `bin/demo ikc` (script `scripts/06c_provision_cpd_fabric.py`) creates the Software Hub objects around them. You do not need to know the Software Hub APIs; the script looks every object up by name and creates only what is missing, so running it again is safe.

```bash
bin/demo governance          # first: creates the root category the enrichment uses
bin/demo ikc setup --dry-run # show what would happen, change nothing
bin/demo ikc setup           # create or adopt everything
bin/demo ikc verify          # look the objects up again, change nothing
```

`setup` is the default action. Add `--run` to run the import and enrichment jobs again even when they already exist, and `--schemas a,b` to import other schemas than the Gold schema. The command reads `.env` ([Full .env example](../configure.md#full-env-example)) and needs the `.venv` virtual environment (it calls `.venv/bin/python`).

| Step | Object (default name, from `.env`) | What the script does |
|---|---|---|
| 1. Project | `ibmas-dlh-medallion-project` (`WXD_CPD_PROJECT`) | Finds it by name, renames an older `ibmas-ingest-demo`, or creates a private project. |
| 2. Connection | `ibmas-watsonx-data-presto-con` (`WXD_CPD_CONNECTION`) | Creates or adopts a watsonx.data [Presto](https://prestodb.github.io/docs/current/) connection in the project and, when found, in the Platform assets catalog. An older `ibmas-presto` is renamed. The API key stored in it is refreshed on every run. |
| 3. Data source definition | `ibmas-watsonx-data-presto-dsd` (`WXD_CPD_DSD`) | Creates or adopts it in the Platform assets catalog (an older `IBMAS-Watsonx-Data-Presto-DSD` is renamed). |
| 4. Metadata import | `ibmas-dlh-medallion-mdi` (`WXD_CPD_MDI`) | Imports `iceberg_data/<Gold schema>` through the connection. The Gold schema is `WXD_CPD_MDI_SCHEMAS`, else `WXD_GOLD_SCHEMA`, else `dbt_demo_gold`. The job runs when the import is new, or with `--run` (the script waits up to 10 minutes). |
| 5. Metadata enrichment | `ibmas-dlh-medallion-mde` (`WXD_CPD_MDE`) | Creates an enrichment on that import: profiling, quality analysis and relationship analysis are on, 1,000 sampled rows, 15 quality checks. It is scoped to the category `Retail Medallion Lakehouse` when that exists. The job runs when new, or with `--run` (up to 25 minutes; the script says about 8). |

What the script does **not** do:

* It does not assign business terms to columns. The enrichment is created with term assignment switched off, so the terms and data classes from `bin/demo governance` are not bound to columns by this script.
* It does not create a governed catalog or publish assets into one. `WXD_CPD_CATALOG` and the `WXD_CPD_PG_*` names appear in `.env.example`, but no script reads them.
* It does not delete anything. There is no cleanup command for these objects.
* `verify` does not check that the jobs finished. It looks the objects up by name and returns an error only when the project is missing.
* It talks to Software Hub with TLS verification switched off.

If the category is missing, the script prints a note and creates the enrichment without a category scope; run `bin/demo governance` and then `bin/demo ikc setup --run`. This flow was read from the code and was not run against a cluster for this rebuild of the docs. The DataStage flows reuse the same project and connection: see the [Quick start](../quickstart.md#5-add-the-other-paths-optional).

## Open-source and IBM capability view

| Capability | Workshop open-source stack | IBM enterprise option |
| --- | --- | --- |
| Technical catalog | OpenMetadata | [watsonx.data](https://www.ibm.com/docs/en/watsonxdata) intelligence capabilities where entitled |
| Business vocabulary and approvals | Configured catalog/governance process | IBM Knowledge Catalog governance artifacts and workflow |
| Data quality | dbt tests and separately composed profiling/validation | watsonx.data intelligence quality profiling, cleansing, and validation; [DataStage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x) Enterprise Plus quality functions where entitled |
| Enterprise lineage and impact | [OpenLineage](https://openlineage.io/docs/)/Marquez runtime events plus catalog metadata | Manta Data Lineage and related governance services |

On Software Hub 5.4.x, the service pages document watsonx.data intelligence
2.4.0 as an integrated governance, lineage, and data-product capability layer.
That is a deployment and entitlement decision; do not imply it is included in
every base watsonx.data installation.

References: [watsonx.data intelligence 2.4.0](https://www.ibm.com/docs/en/software-hub/5.4.x?topic=services-watsonxdata-intelligence),
[IBM Knowledge Catalog 5.4](https://www.ibm.com/docs/en/software-hub/5.4.x?topic=services-knowledge-catalog),
and [DataStage 5.4](https://www.ibm.com/docs/en/software-hub/5.4.x?topic=services-datastage).

Official documentation of the products named on this page: [Marquez](https://marquezproject.github.io/marquez/).

## Where to go next

Back: [Trace it with lineage](lineage.md)  
Next: [See the enterprise view](platform-choice.md)

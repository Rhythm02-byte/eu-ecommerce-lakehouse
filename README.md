# EU e-commerce lakehouse on Azure Databricks

Eurostat e-commerce data loaded through a bronze → silver → gold lakehouse on **Azure Databricks**,
stored in **Azure Data Lake Storage Gen2**, reported in **Power BI**, with the Azure resources defined
in **Bicep** and deployed from **GitHub Actions**. It is the cloud version of
[`eu-ecommerce-market`](https://github.com/Rhythm02-byte/eu-ecommerce-market), which does the same analysis on PostgreSQL.

```
Eurostat .tsv ──► raw volume ──► bronze (raw lines, Delta)
                                    │  parse ':' as NULL, split status flags, one row per year
                                    ▼
                                 silver (typed) ── 5 data quality rules (4 stop the run)
                                    ▼
                                 gold: fact_observation · dim_country · dim_indicator
                                       kpi_germany_vs_eu · dq_report ──► Power BI
```

The gold layer has the same nine indicators as the PostgreSQL project. A test checks that all 2,395 fact rows
(value, flag and source dataset) are identical in both.

## Two targets, one codebase
| Target | Runs on | Storage | Cost |
|---|---|---|---|
| `free` (default) | Databricks Free Edition | Managed volume and tables | none |
| `azure` | Azure Databricks | This project's own ADLS Gen2 account, read through a managed identity | see "Cost" |

Both use serverless compute and Unity Catalog. New Azure Databricks workspaces no longer include the Hive metastore, and
student and trial subscriptions often don't have the CPU quota for a normal cluster.

## Datasets
| File | Content |
|---|---|
| `isoc_ec_esels` | Enterprises selling online |
| `isoc_ec_evals` | E-commerce share of enterprise turnover |
| `isoc_ec_ibuy`, `isoc_ec_ib20` | Individuals buying online, before and from 2020 |
| `isoc_ec_ibos` | Where online shoppers buy from (national, EU, non-EU sellers) |
| `codelist_GEO` | Country names |

Source: Eurostat, accessed 2026-11-02 (see `manifest.json` in `eu-ecommerce-market/data/raw`).
`tests/data/eurostat` holds an extract of these files: the lines behind the nine indicators plus a sample of other lines.

## Layout
| Path | What it does |
|---|---|
| `src/lakehouse/series.py` | The nine indicators and their Eurostat codes |
| `src/lakehouse/pipeline.py` | PySpark bronze, silver, quality checks, gold |
| `src/lakehouse/parse.py` | The parsing rules in plain Python, used to cross-check the Spark version |
| `src/lakehouse/run.py` | Databricks job entry point |
| `databricks.yml` | Bundle: schema, volume and serverless job for both targets |
| `infra/main.bicep` | Storage account, Databricks workspace, managed identity and its role |
| `scripts/` | `deploy_azure.sh`, `upload_raw.sh`, `teardown.sh`, `make_fixture.py` |
| `.github/workflows/` | `ci.yml`: tests and Bicep build on every push. `deploy.yml`: manual infrastructure deployment (OIDC) |
| `docs/powerbi.md` | Connecting Power BI, model, DAX measures, report pages |

## Data quality rules
Results are saved to `gold_dq_report` on every run, including failed ones.

| Rule | Stops the run |
|---|---|
| `geo` and `year` never empty | yes |
| percentage units (`PC_*`) between 0 and 100 | yes |
| every cell is a number, a known status flag, or `:` | yes |
| no duplicate keys (in silver, and again in the fact table) | yes |
| countries with no values at all | no, warning only |

## Tests
```bash
uv venv --python 3.11 && uv pip install -r requirements-dev.txt
.venv/bin/pytest -v
```
The parser tests run anywhere. The Spark tests need Java 17; they are skipped without it and run in CI.
`RAW_DIR=../eu-ecommerce-market/data/raw .venv/bin/pytest -k "matches or cover or saved"` runs the same checks on the full Eurostat files.

## Run it for free
1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition) and install the
   [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html).
2. `databricks auth login --host <workspace URL>`
3. `databricks bundle deploy`
4. `scripts/upload_raw.sh`
5. `databricks bundle run lakehouse_pipeline`

## Run it on Azure
1. `az login`, then create a **budget alert** (Cost Management → Budgets).
2. `scripts/deploy_azure.sh` creates the resources, uploads the data and runs the job once.
   You need permission to assign roles in the subscription (Owner, or Role Based Access Control Administrator).
3. Build the report: [`docs/powerbi.md`](docs/powerbi.md).
4. `scripts/teardown.sh` when the screenshots are done.

## Cost
- Storage costs cents for this data size. Serverless compute is billed only while the job or the SQL warehouse runs;
  the warehouse stops by itself after its idle time.
- The job has a 30-minute timeout, so a stuck run can't keep billing.
- A budget alert only warns. It does not stop spending, so run the teardown script.

## Status and limits
- Pipeline: run on Databricks Free Edition on 2026-12-25 with the full Eurostat files, in about 2 minutes. All 2,395 fact rows match the PostgreSQL project, and no quality rule was violated.
- Azure: **not deployed yet**. Bicep compiles and the `azure` target resolves, but `deploy_azure.sh` has never run.
- Power BI report: not built yet.
- Every run is a full reload. That suits a dataset Eurostat republishes as a whole; it would not suit large daily increments.

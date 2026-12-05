# EU e-commerce lakehouse on Azure Databricks

Eurostat e-commerce data loaded through a bronze → silver → gold lakehouse on **Azure Databricks**,
stored in **Azure Data Lake Storage Gen2**, reported in **Power BI**, with the Azure resources defined
in **Bicep** and deployed from **GitHub Actions**. It is the cloud version of
[`eu-ecommerce-market`](https://github.com/Rhythm02-byte/eu-ecommerce-market), which does the same analysis on PostgreSQL.

```
Eurostat .tsv ──► ADLS raw ──► bronze (raw lines, Delta)
                                  │  parse ':' as NULL, split status flags, one row per year
                                  ▼
                               silver (typed, tested) ── 4 data quality rules (3 block the run)
                                  ▼
                               gold: fact_indicator · dim_geo · kpi_germany_vs_eu ──► Power BI
```

## Datasets
| File | Content |
|---|---|
| `isoc_ec_ib20` | Internet purchases by individuals, 2020–2025 (incl. cross-border) |
| `isoc_ec_esels` | Enterprises selling online, 2010–2025 |
| `codelist_GEO` | Country names |

Source: Eurostat (see `manifest.json` in `eu-ecommerce-market/data/raw`).

## Layout
| Path | What it does |
|---|---|
| `src/lakehouse/parse.py` | Pure-Python cell/row parsing rules (`"6.93 b"` → `6.93`, flag `b`) |
| `src/lakehouse/pipeline.py` | PySpark bronze, silver, quality checks, gold |
| `src/lakehouse/run.py` | Databricks job entry point |
| `infra/main.bicep` | Storage account (HNS on) + Databricks workspace |
| `databricks.yml` | Asset Bundle: single-node job cluster running the pipeline |
| `.github/workflows/ci.yml` | Tests (with Spark + Java) and Bicep build on every push |
| `.github/workflows/deploy.yml` | Manual infrastructure deployment (OIDC, no stored passwords) |
| `scripts/upload_raw.sh`, `scripts/teardown.sh` | Upload source files; delete everything |
| `docs/powerbi.md` | Connecting Power BI, DAX measures, report pages |

## Data quality rules
| Rule | Blocks the run |
|---|---|
| `geo` and `year` never empty | yes |
| percentage units (`PC_*`) between 0 and 100 | yes |
| no duplicate keys | yes |
| countries with no values at all | warning only |

## Tests
```bash
pip install -r requirements-dev.txt
pytest -v
```
The parser tests run anywhere. The Spark tests need Java 17; they are skipped without it and run in CI.
One Spark test checks that the Spark silver step and the pure-Python parser give identical rows.

## Deploy (costs money: read "Cost" first)
1. `az login`, then create a **budget alert** on the subscription (Cost Management → Budgets).
2. `az group create -n rg-euecom -l germanywestcentral`
   `az deployment group create -g rg-euecom -f infra/main.bicep` (or run the *deploy-infra* workflow).
3. `scripts/upload_raw.sh <storageAccount>`
4. Put the storage key in a Databricks secret: `databricks secrets create-scope lakehouse`,
   then `databricks secrets put-secret lakehouse storage-key`.
5. `pip install build && databricks bundle deploy --var storage_account=<storageAccount>`,
   then `databricks bundle run lakehouse_pipeline`.
6. Build the report: [`docs/powerbi.md`](docs/powerbi.md).
7. `scripts/teardown.sh` when the screenshots are done.

## Cost
- The storage account costs cents for this data size. The Databricks job cluster (one `Standard_DS3_v2`, single node)
  is the main cost and only runs while the job runs.
- Use Databricks Free Edition for development (no Azure needed), and Azure only for the final deployed run.
- Teardown deletes the resource group and the Databricks managed resource group.

## Status and limits
- Parser and data quality logic: tested locally (9 tests).
- Spark pipeline: tested in CI only; **not yet run on Azure Databricks**.
- Bicep and bundle files: **not yet deployed**; the cluster's `spark_version` and node type may need updating to what your region offers.
- Storage access uses an account key from a Databricks secret, which is simple for a demo. A production setup would use Unity Catalog with a managed identity.
- Power BI report: not built yet (needs Windows for Desktop).

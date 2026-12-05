# Power BI report on the gold tables

## 1. Make the gold tables visible to SQL
Run once in a Databricks notebook or the SQL editor (replace `<acct>`):

```sql
CREATE SCHEMA IF NOT EXISTS hive_metastore.euecom;
CREATE TABLE IF NOT EXISTS hive_metastore.euecom.fact_indicator
  USING DELTA LOCATION 'abfss://lake@<acct>.dfs.core.windows.net/gold/fact_indicator';
CREATE TABLE IF NOT EXISTS hive_metastore.euecom.dim_geo
  USING DELTA LOCATION 'abfss://lake@<acct>.dfs.core.windows.net/gold/dim_geo';
CREATE TABLE IF NOT EXISTS hive_metastore.euecom.kpi_germany_vs_eu
  USING DELTA LOCATION 'abfss://lake@<acct>.dfs.core.windows.net/gold/kpi_germany_vs_eu';
```

With Unity Catalog you need an external location for the `lake` container first; for this demo `hive_metastore` is simpler.

## 2. Connect
Power BI Desktop (Windows) → Get data → **Azure Databricks** → server hostname and HTTP path
from the cluster's (or SQL warehouse's) *Connection details* tab → Import mode → pick the three tables.
Model: `dim_geo[geo]` 1 → * `fact_indicator[geo]`.

No Windows PC: open the gold tables in a Databricks SQL dashboard or Looker Studio instead, and say so in the README.

## 3. Measures (DAX)
```DAX
Avg value % = AVERAGE ( fact_indicator[value] )
Germany % = CALCULATE ( [Avg value %], fact_indicator[geo] = "DE" )
EU27 % = CALCULATE ( [Avg value %], fact_indicator[geo] = "EU27_2020" )
Gap (pp) = [Germany %] - [EU27 %]
Germany rank =
VAR yr = MAX ( fact_indicator[year] )
VAR de = CALCULATE ( [Avg value %], fact_indicator[geo] = "DE", fact_indicator[year] = yr )
RETURN
    COUNTROWS (
        FILTER (
            ALL ( dim_geo ),
            NOT dim_geo[is_aggregate]
                && CALCULATE ( [Avg value %], fact_indicator[year] = yr ) > de
        )
    ) + 1
```

## 4. Pages
1. **Germany vs EU27**: line chart of `Germany %` and `EU27 %` by year, slicer on `indic_is`; card with `Gap (pp)`.
2. **Country ranking**: bar chart of `Avg value %` by `geo_name` for the latest year, aggregates filtered out.
3. **Data quality**: table of the pipeline's quality report (paste from the job output) and the count of flagged values (`flag` not blank).

Save screenshots to `docs/img/` for the README. The `.pbix` is git-ignored until you decide to commit it.

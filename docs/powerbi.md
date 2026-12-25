# Power BI report on the gold tables

The pipeline writes five tables to `<catalog>.euecom` (`workspace` on Free Edition, `dbw_euecom` on Azure):
`gold_fact_observation`, `gold_dim_country`, `gold_dim_indicator`, `gold_kpi_germany_vs_eu`, `gold_dq_report`.

## 1. Connect
Get the server hostname and HTTP path in Databricks: **SQL Warehouses → your warehouse → Connection details**.

- **Windows, Power BI Desktop:** Get data → *Azure Databricks* (Azure) or *Databricks* (Free Edition).
  Sign in with Entra ID on Azure, or a personal access token on Free Edition. Choose **Import**, so the warehouse can stop after loading.
- **Mac, Azure workspace:** in Catalog Explorer open the `euecom` schema → *Use with BI tools* →
  *Publish to Power BI workspace*. Then build the report in the browser at app.powerbi.com. This needs a work or school account.
- **Neither available:** build the same pages as a Databricks AI/BI dashboard, and say so in the README.

## 2. Model
| From (one) | To (many) |
|---|---|
| `gold_dim_country[geo]` | `gold_fact_observation[geo]` |
| `gold_dim_indicator[series_key]` | `gold_fact_observation[series_key]` |

`gold_dq_report` stays unconnected. `gold_kpi_germany_vs_eu` is not needed in the model; use it to check the measures.

## 3. Measures (DAX)
The indicators have different units, so averaging across them means nothing. `Value` is therefore blank
unless exactly one indicator is selected.

```DAX
Value =
IF ( HASONEVALUE ( gold_dim_indicator[series_key] ), AVERAGE ( gold_fact_observation[value] ) )

Germany = CALCULATE ( [Value], REMOVEFILTERS ( gold_dim_country ), gold_dim_country[geo] = "DE" )

EU27 = CALCULATE ( [Value], REMOVEFILTERS ( gold_dim_country ), gold_dim_country[geo] = "EU27_2020" )

Gap (pp) = IF ( NOT ISBLANK ( [Germany] ) && NOT ISBLANK ( [EU27] ), [Germany] - [EU27] )

Germany rank =
VAR yr =
    CALCULATE (
        MAX ( gold_fact_observation[year] ),
        REMOVEFILTERS ( gold_dim_country ),
        gold_dim_country[geo] = "DE"
    )
VAR de = CALCULATE ( [Germany], gold_fact_observation[year] = yr )
RETURN
    IF (
        NOT ISBLANK ( de ),
        COUNTROWS (
            FILTER (
                CALCULATETABLE ( VALUES ( gold_dim_country[geo] ), REMOVEFILTERS ( gold_dim_country ), gold_dim_country[is_eu27] = TRUE () ),
                CALCULATE ( [Value], gold_fact_observation[year] = yr ) > de
            )
        ) + 1
    )
```

## 4. Pages
Put a **single-select** slicer on `gold_dim_indicator[label]` on pages 1 and 2.

1. **Germany vs EU-27**: line chart of `Germany` and `EU27` by year, card with `Gap (pp)`.
2. **Country ranking**: bar chart of `Value` by `country`, filtered to one year and `is_eu27 = TRUE`; card with `Germany rank`.
3. **Data quality**: table of `gold_dq_report`, and the count of rows with a `flag`.

## 5. Check before publishing
| Indicator | Year | Germany | EU-27 | Rank |
|---|---|---|---|---|
| Individuals who bought online in the last 12 months | 2025 | 81.38 | 73.56 | 7 |
| Buying from any foreign seller | 2023 | 25.00 | 40.24 | 25 |
| Enterprises with e-commerce sales | 2025 | 23.11 | 23.59 | 17 |

Save screenshots to `docs/img/` for the README.

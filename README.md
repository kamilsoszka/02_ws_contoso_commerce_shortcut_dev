# Contoso Commerce — Microsoft Fabric Analytics (OneLake Shortcut, Direct Lake & PBIR)

[![CI](https://github.com/kamilsoszka/02_ws_contoso_commerce_shortcut_dev/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/02_ws_contoso_commerce_shortcut_dev/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse%20%26%20Direct%20Lake-742774?logo=microsoft&logoColor=white)](https://www.microsoft.com/microsoft-fabric)
[![Power BI](https://img.shields.io/badge/Power%20BI-PBIR-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![PySpark](https://img.shields.io/badge/PySpark-Medallion%20Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Ruff](https://img.shields.io/badge/Lint%20%26%20Format-Ruff-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

End-to-end Microsoft Fabric analytics project that ingests 10 years of Contoso retail data (`2016–2025`, `2,349,091` fact rows) from SharePoint/OneDrive via a OneLake Shortcut into a Medallion Delta Lakehouse (`lh_contoso_commerce`), serves a Direct Lake semantic model (`02_sm_contoso_commerce`) with 14 DAX measures, and automates a 3-page Power BI PBIR report.

---

## Business Insights (2016–2025)

*Insights below summarize the synthetic Contoso sample dataset (`2016–2025`) in the live Direct Lake report.*

![Executive Overview](docs/images/page-1-executive-overview.png)

- **Online channel leads revenue:** Online sales generate `$0.90bn` (~39% of `$2.30bn` total Net Sales), ahead of the largest physical market, the United States (`$0.72bn`, ~31%), followed by the UK (`$0.16bn`), Germany (`$0.15bn`), and Canada (`$0.15bn`).
- **Computers dominate category mix:** Computers account for `$0.98bn` Net Sales (~43% of total, `$0.55bn` gross margin)—about 2.6× Cell phones (`$0.38bn`)—with Adventure Works leading all brands (`$0.50bn`).
- **Stable margin through revenue cycle:** Annual revenue grew from `$0.06bn` (2016) to a 2023 peak (`$0.45bn`) before moderating in 2024 (`$0.33bn`) and 2025 (`$0.30bn`), while Gross Margin % held steady between `55.7%` and `56.1%` (`55.89%` overall).
- **Order rhythm and fulfillment:** In this synthetic dataset, Saturday volume (`$0.53bn`) is ~9× Sunday (`$0.06bn`); USD represents `50.79%` of orders (`980.67K` total, `$2.34K` AOV, `7.38M` units), and average order-to-delivery time is `1.35 days`.

---

## Data Source & Provenance

- **Origin:** Synthetic retail sample dataset based on SQLBI's open-source [Contoso Data Generator V2](https://github.com/sql-bi/Contoso-Data-Generator-V2), extended to cover `2016–2025` across 8 CSV files (`sales.csv`, `orders.csv`, `orderrows.csv`, `customer.csv`, `product.csv`, `store.csv`, `date.csv`, `currencyexchange.csv`; `~361 MB` total).
- **Ingestion pattern:** The CSVs are synthetic benchmark data stored externally in SharePoint/OneDrive and mounted into `lh_contoso_commerce` at `Files/contoso-clean-source` via a OneLake Shortcut (not committed to Git).

---

## Architecture

```mermaid
flowchart LR
    SP["SharePoint / OneDrive<br/>8 Contoso CSVs (~361 MB)"] -->|OneLake Shortcut| OL["Files/contoso-clean-source"]
    OL -->|02_nb_bronze_ingestion| BR["Bronze Delta (8 tables)<br/>+ dbo.etl_run_log"]
    BR -->|02_nb_silver_transformation<br/>try_cast & DQ Quarantine| SV["Silver Delta (8 tables)<br/>+ dbo.dq_quarantine"]
    SV -->|02_nb_gold_star_schema<br/>Grain Gate & Dedup| GD["Gold Star Schema (7 tables)<br/>gold_fact_sales + 5 dims + gold_measures"]
    GD -->|Direct Lake| SM["02_sm_contoso_commerce<br/>6 Relationships + 14 DAX KPIs"]
    SM -->|02_nb_report_builder| RP["02_rp_contoso_commerce_executive<br/>3-Page PBIR Report"]
```

| Component | Role | Verified State |
| --- | --- | --- |
| `02_nb_bronze_ingestion` | Shortcut CSV ingestion + column collision check | 8 `bronze_*` tables |
| `02_nb_silver_transformation` | ANSI-safe `try_cast`/`try_to_date` + quarantine | 8 `silver_*` tables, `0` rows in `dq_quarantine` |
| `02_nb_gold_star_schema` | Deterministic dedup + pre-write grain check | 7 `gold_*` tables (`2,349,091` fact rows) |
| `02_nb_report_builder` | Automated PBIR deployment via `FabricRestClient` | 3-page Power BI PBIR report |
| `02_nb_workspace_blueprint_exporter` | *Diagnostic utility (not an ETL step)* | Audits workspace items, Delta counts & Direct Lake |

---

## Data Quality & Currency Handling

- **ANSI-safe typing & quarantine:** `src/contoso_analytics/transforms.py` validates column name normalization collisions, casts dates and numbers via `try_to_date` / `try_cast` (Spark 3.5 & 4.x safe), routes invalid records to `dbo.dq_quarantine`, and enforces `(orderkey, linenumber)` uniqueness via `require_unique_key` before writing `gold_fact_sales`, while `dbo.etl_run_log` records UTC run telemetry across Bronze, Silver, and Gold (`22` logged runs).
- **Currency normalization:** Although `sales.csv` includes `currency_code` (`USD`, `EUR`, `CAD`, `GBP`, `AUD`) and `exchange_rate`, Spark SQL checks on `gold_fact_sales` show that `unit_price`, `net_price`, and `unit_cost` are already normalized to USD (`AVG(unit_price)` is `$321–$343` per currency, matching fixed multipliers of catalog `price`). Summing revenue and margin in USD across currencies is therefore consistent.

---

## Semantic Model (`02_sm_contoso_commerce`)

TMDL-hardened Direct Lake model (`directLakeOnly`, Auto Date/Time disabled, implicit measures discouraged, all keys and raw fact columns hidden, non-currency numeric columns formatted without `$`, and `latitude`/`longitude` categorized). It defines 5 active `m:1` relationships and 1 inactive relationship (`gold_fact_sales[delivery_date_key] -> gold_dim_date[datekey]`) activated via `USERELATIONSHIP`.

<details>
<summary>View all 14 DAX measures in <code>gold_measures</code></summary>

| Display Folder | Measure | Definition |
| --- | --- | --- |
| Sales KPIs | `Gross Sales` | `SUM(gold_fact_sales[gross_sales_amount])` |
| Sales KPIs | `Net Sales` | `SUM(gold_fact_sales[net_sales_amount])` |
| Sales KPIs | `Total Cost` | `SUM(gold_fact_sales[cost_amount])` |
| Sales KPIs | `Margin` | `SUM(gold_fact_sales[margin_amount])` |
| Sales KPIs | `Margin %` | `DIVIDE([Margin], [Net Sales])` |
| Sales KPIs | `Discount Amount` | `[Gross Sales] - [Net Sales]` |
| Sales KPIs | `Discount %` | `DIVIDE([Discount Amount], [Gross Sales])` |
| Sales KPIs | `Average Order Value` | `DIVIDE([Net Sales], [Orders])` |
| Volume KPIs | `Orders` | `DISTINCTCOUNT(gold_fact_sales[orderkey])` |
| Volume KPIs | `Units Sold` | `SUM(gold_fact_sales[quantity])` |
| Time Intelligence | `Net Sales YoY %` | `DATEADD(gold_dim_date[date], -1, YEAR)` YoY growth |
| Delivery KPIs | `Delivered Net Sales` | `CALCULATE([Net Sales], USERELATIONSHIP(..., delivery_date_key))` |
| Delivery KPIs | `Delivered Orders` | `CALCULATE([Orders], USERELATIONSHIP(..., delivery_date_key))` |
| Delivery KPIs | `Avg Delivery Days` | `AVERAGEX` over `DATEDIFF(order_date, delivery_date, DAY)` |

</details>

---

## Report Pages (PBIR)

Page 1 (*Executive Overview*) is shown at the top. The remaining two pages cover product profitability and store/customer performance:

### Page 2 — Products & Margin
![Products & Margin](docs/images/page-2-products-margin.png)

### Page 3 — Stores & Customers
![Stores & Customers](docs/images/page-3-stores-customers.png)

---

## Testing & CI

GitHub Actions (`.github/workflows/ci.yml`) runs on every push and PR:
- `ruff check .` and `ruff format --check .`
- `pytest` (`17` tests): PySpark + `chispa` transform tests (`tests/test_transforms.py`) and static TMDL, PBIR, and notebook hygiene validators (`tests/test_validators.py`), including a repository-wide integration check.

---

## Repository Structure

```text
├── .github/workflows/ci.yml                    # Ruff, PySpark/chispa pytest & secret scan
├── pyproject.toml                              # Package & tool configuration
├── SECURITY.md                                 # Auth & OneLake Shortcut security policy
├── LICENSE                                     # MIT License
├── src/contoso_analytics/
│   ├── transforms.py                           # Reusable PySpark DQ, dedup & Gold transforms
│   └── validators.py                           # Static TMDL, PBIR & notebook hygiene validators
├── tests/                                      # 17 unit & repo-wide integration tests
├── 02_nb_bronze_ingestion.Notebook/            # Pipeline step 1: Shortcut CSV -> Bronze Delta
├── 02_nb_silver_transformation.Notebook/       # Pipeline step 2: ANSI typing & dq_quarantine
├── 02_nb_gold_star_schema.Notebook/            # Pipeline step 3: Star Schema & grain gate
├── 02_nb_report_builder.Notebook/              # Pipeline step 4: PBIR deployment via FabricRestClient
├── 02_nb_workspace_blueprint_exporter.Notebook/# Diagnostic tool: workspace & Delta inventory
├── 02_sm_contoso_commerce.SemanticModel/       # Direct Lake TMDL semantic model (14 measures)
├── 02_rp_contoso_commerce_executive.Report/    # 3-page PBIR report definition
├── lh_contoso_commerce.Lakehouse/              # Lakehouse metadata (dbo schema)
└── docs/images/                                # Report screenshots
```

---

## Known Limitations

- **Manual notebook execution:** The 4 pipeline notebooks (`bronze` → `silver` → `gold` → `report_builder`) are run sequentially by hand; no Fabric Data Pipeline item is included in this workspace.
- **External source dependency:** The OneLake Shortcut points to an external SharePoint/OneDrive folder managed via Fabric Connections outside Git (`SECURITY.md`).
- **Git diff on `definition.pbir`:** Running `02_nb_report_builder` writes workspace-specific `semanticmodelid` (`byConnection`), which can create a 1-file diff in Fabric Git Integration.
- **Model & DAX trade-offs:** `Year` slicers may display a `(Blank)` entry in Direct Lake, `Top 5 Customers Leaderboard` separates same-name customers across countries (`Mary J Miller` in US vs. Canada), and `Avg Delivery Days` evaluates row-level `AVERAGEX` over `2.35M` rows.

---

## How to Reproduce

### Local / Codespaces (Lint & Tests)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check . && pytest -v
```

### Microsoft Fabric Workspace
1. Connect a Fabric workspace (`Trial` or `F2+`) to `main` via **Git Integration** and run **Source control → Update all**.
2. Provide the 8 synthetic Contoso CSV files (generated via [Contoso Data Generator V2](https://github.com/sql-bi/Contoso-Data-Generator-V2) or your OneDrive/SharePoint copy) at `Files/contoso-clean-source` inside `lh_contoso_commerce` (either as a OneLake Shortcut or direct upload).
3. Run the 4 pipeline notebooks manually in order: `02_nb_bronze_ingestion` → `02_nb_silver_transformation` → `02_nb_gold_star_schema` → `02_nb_report_builder`. *(Optional: run `02_nb_workspace_blueprint_exporter` afterward to verify workspace inventory and row counts.)*
4. Open `02_rp_contoso_commerce_executive` and click **Refresh**.

---

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.

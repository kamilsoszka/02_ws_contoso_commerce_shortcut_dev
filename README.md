# Contoso Commerce — End-to-End Microsoft Fabric Analytics (OneLake Shortcut, Direct Lake & PBIR)

[![CI](https://github.com/kamilsoszka/02_ws_contoso_commerce_shortcut_dev/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/02_ws_contoso_commerce_shortcut_dev/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-End--to--End%20Analytics-742774?logo=microsoft&logoColor=white)](https://www.microsoft.com/microsoft-fabric)
[![OneLake](https://img.shields.io/badge/OneLake-Shortcut%20Ingestion-0078D4?logo=microsoftazure&logoColor=white)](https://learn.microsoft.com/fabric/onelake/onelake-shortcuts)
[![Power BI](https://img.shields.io/badge/Power%20BI-Direct%20Lake%20%2B%20PBIR-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![PySpark](https://img.shields.io/badge/PySpark-Medallion%20Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Ruff](https://img.shields.io/badge/Lint%20%26%20Format-Ruff-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end **Microsoft Fabric** analytics engineering project ingesting Contoso retail data (`2016–2025`, `2,349,091` fact rows) from **SharePoint / OneDrive via a OneLake Shortcut** into a governed **Medallion Delta Lakehouse (`lh_contoso_commerce`)**, modeled in **Direct Lake (`02_sm_contoso_commerce`)** with **14 DAX KPIs** (including inactive-relationship time intelligence via `USERELATIONSHIP`), and delivered as a **3-page Executive PBIR Report** automated via `sempy.fabric.FabricRestClient`.

---

## Executive Snapshot (Verified Live in Fabric)

| Metric / Artifact | Verified Live Value | Notes |
| --- | --- | --- |
| **Time Horizon** | `2016–2025` (10 years) | `2025` alone: `388,544` rows (`$299.95M` Net Sales) |
| **Fact Grain (`gold_fact_sales`)** | `2,349,091` rows (`22` cols) | Composite key `(orderkey, linenumber)` validated pre-write |
| **Net Sales / Gross Sales** | `$2.30bn` / `$2.44bn` | USD-normalized across 5 currencies (`USD, EUR, CAD, GBP, AUD`) |
| **Gross Margin / Margin %** | `$1.28bn` / `55.89%` | Computed dynamically across all dimensions |
| **Orders / Units Sold / AOV** | `980.67K` / `7.38M` / `$2.34K` | `1.35 days` Avg Delivery Days (`USERELATIONSHIP`) |
| **Lakehouse Tables (`dbo`)** | `25` Delta tables | `8` Bronze, `8` Silver, `7` Gold, `dq_quarantine` (`0` rows), `etl_run_log` (`22` runs) |
| **Automated Quality Suite** | `17/17` tests passing | `pytest` + `chispa` Spark tests + static TMDL / PBIR / notebook validators |

---

## Architecture

```mermaid
flowchart LR
    SP["SharePoint / OneDrive<br/>8 Contoso CSVs (~361 MB)"] -->|OneLake Shortcut| OL["Files/contoso-clean-source"]
    OL -->|02_nb_bronze_ingestion| BR["Bronze Delta (8 tables)<br/>+ dbo.etl_run_log"]
    BR -->|02_nb_silver_transformation<br/>ANSI try_cast / DQ Quarantine| SV["Silver Delta (8 tables)<br/>+ dbo.dq_quarantine"]
    SV -->|02_nb_gold_star_schema<br/>Grain Gate & Dedup| GD["Gold Star Schema (7 tables)<br/>gold_fact_sales + 5 dims + gold_measures"]
    GD -->|Direct Lake directLakeOnly| SM["02_sm_contoso_commerce<br/>6 Relationships + 14 DAX KPIs"]
    SM -->|02_nb_report_builder<br/>FabricRestClient PBIR| RP["02_rp_contoso_commerce_executive<br/>3-Page Executive Report"]
    CI["GitHub Actions CI<br/>Ruff + PySpark/Chispa + TMDL/PBIR Validators"] -.->|Git Integration| GD
```

---

## Data Engineering & Quality Guarantees

### 1. ANSI-Safe Medallion Pipeline (`src/contoso_analytics/transforms.py`)
- **Column Collision Guard:** `normalize_dataframe_columns` normalizes headers to `snake_case` and raises an explicit error if two columns collide after normalization.
- **Spark 3.5 & 4.x ANSI-Safe Casting:** `apply_data_types_with_dq` uses `try_cast` and `try_to_date` (handling `start_date`, `end_date`, `birth_date`, numeric amounts, and integer keys) so malformed values never abort batch ingestion silently or crash ANSI mode.
- **Non-Blocking Data Quality Quarantine (`dbo.dq_quarantine`):** Invalid rows (unparseable dates/numerics, null keys, negative/non-positive quantities) are routed with failure reasons and UTC timestamps into `dbo.dq_quarantine` (`0` rows quarantined on the verified clean dataset).
- **Deterministic Deduplication & Grain Gate:** `deduplicate_customer_latest` uses deterministic tie-breaking, and `require_unique_key` validates `(orderkey, linenumber)` **before** writing `gold_fact_sales` (replacing silent `dropDuplicates`).
- **Operational Observability (`dbo.etl_run_log`):** Every Bronze, Silver, and Gold run logs UTC timestamps, layer, table name, row counts, and status (`22` runs logged).

### 2. Currency Normalization Note (Verified via Spark SQL)
- Although `sales.csv` records `currency_code` (`USD`, `EUR`, `CAD`, `GBP`, `AUD`) alongside `exchange_rate`, Spark SQL inspection on `gold_fact_sales` confirmed that `unit_price`, `net_price`, and `unit_cost` are **already normalized to USD** (`AVG(unit_price)` is `$321–$343` per currency, and sampled `EUR`/`GBP` rows are exact `0.60`/`0.70`/`0.75`/`0.80` catalog multiples of `gold_dim_product.price`, independent of `exchange_rate`).
- Therefore, aggregating `Net Sales`, `Gross Sales`, and `Margin` in USD (`$`) across currencies is mathematically consistent and explicitly documented in DAX measure descriptions and report subtitles.

---

## Direct Lake Semantic Model (`02_sm_contoso_commerce`)

Hardened in **TMDL** (`directLakeBehavior: directLakeOnly`, `__PBI_TimeIntelligenceEnabled = 0`, `discourageImplicitMeasures`, `PBI_RemovedChildren` stripped, all surrogate keys / technical columns / raw fact columns hidden with `isHidden` and `summarizeBy: none`, physical attributes `square_meters` and `weight` formatted cleanly without `$`, and `latitude`/`longitude` categorized geographically).

### Relationships (6)
- **Active (`m:1`):** `order_date_key -> gold_dim_date[datekey]`, `customerkey -> gold_dim_customer[customerkey]`, `productkey -> gold_dim_product[productkey]`, `storekey -> gold_dim_store[storekey]`, `currency_code -> gold_dim_currency[currency_code]`.
- **Inactive (`m:1`, `isActive: false`):** `delivery_date_key -> gold_dim_date[datekey]`, activated dynamically in DAX via `USERELATIONSHIP`.

### 14 Governed DAX Measures (`gold_measures`)

| Display Folder | Measure | Logic / Purpose |
| --- | --- | --- |
| **Sales KPIs** | `Gross Sales` | `SUM(gold_fact_sales[gross_sales_amount])` |
| **Sales KPIs** | `Net Sales` | `SUM(gold_fact_sales[net_sales_amount])` |
| **Sales KPIs** | `Total Cost` | `SUM(gold_fact_sales[cost_amount])` |
| **Sales KPIs** | `Margin` | `SUM(gold_fact_sales[margin_amount])` |
| **Sales KPIs** | `Margin %` | `DIVIDE([Margin], [Net Sales])` |
| **Sales KPIs** | `Discount Amount` | `[Gross Sales] - [Net Sales]` |
| **Sales KPIs** | `Discount %` | `DIVIDE([Discount Amount], [Gross Sales])` |
| **Sales KPIs** | `Average Order Value` | `DIVIDE([Net Sales], [Orders])` |
| **Volume KPIs** | `Orders` | `DISTINCTCOUNT(gold_fact_sales[orderkey])` |
| **Volume KPIs** | `Units Sold` | `SUM(gold_fact_sales[quantity])` |
| **Time Intelligence** | `Net Sales YoY %` | `DATEADD(gold_dim_date[date], -1, YEAR)` growth rate |
| **Delivery KPIs** | `Delivered Net Sales` | `CALCULATE([Net Sales], USERELATIONSHIP(..., delivery_date_key))` |
| **Delivery KPIs** | `Delivered Orders` | `CALCULATE([Orders], USERELATIONSHIP(..., delivery_date_key))` |
| **Delivery KPIs** | `Avg Delivery Days` | `AVERAGEX` over `DATEDIFF(order_date, delivery_date, DAY)` |

---

## Executive Power BI Report (`02_rp_contoso_commerce_executive`)

Generated programmatically in **PBIR** format by `02_nb_report_builder` using `sempy.fabric.FabricRestClient()` (zero hardcoded GUIDs, tokens, or manual `Bearer` headers), with deterministic visual IDs, human-friendly `displayName` projections, synced dropdown slicers, custom JSON theme (`ContosoExecutiveTheme`), and zero scrollbars across all charts and Top-5 leaderboards.

### Page 1 — Executive Overview
![Executive Overview](docs/images/page-1-executive-overview.png)

### Page 2 — Products & Margin
![Products & Margin](docs/images/page-2-products-margin.png)

### Page 3 — Stores & Customers
![Stores & Customers](docs/images/page-3-stores-customers.png)

---

## Engineering Quality, Testing & CI/CD

Every commit on `main` is verified by **GitHub Actions** (`.github/workflows/ci.yml` on Python 3.12 + Java 17):
1. **Lint & Format:** `ruff check .` and `ruff format --check .`
2. **PySpark + Chispa + Repo-Wide Validator Suite (`17` tests):**
   - `tests/test_transforms.py` (`10` tests): column normalization & collision detection, ANSI-safe casting & DQ quarantine splitting, deterministic customer deduplication, Gold grain validation, and referential integrity checks.
   - `tests/test_validators.py` (`7` tests): positive/negative tests for `validate_tmdl_model`, `validate_pbir_report`, `validate_notebooks_hygiene`, plus `test_repository_artifacts_pass_all_validators` validating the live repository TMDL, PBIR, and notebooks on every build.
3. **Secret & Hygiene Scan:** verifies zero `getpass()`, `input()`, `getToken()`, manual `Bearer` headers, or hardcoded workspace/report GUIDs in any `*.Notebook/notebook-content.py`.

---

## Repository Structure

```text
├── .github/workflows/ci.yml                 # Ruff, PySpark/chispa pytest, repo validators & secret scan
├── pyproject.toml                           # Package metadata, Ruff & Pytest configuration
├── SECURITY.md                              # Authentication & OneLake Shortcut security policy
├── src/contoso_analytics/
│   ├── transforms.py                        # Reusable PySpark DQ, dedup, grain & Gold transforms
│   └── validators.py                        # Static TMDL, PBIR & notebook hygiene validators
├── tests/
│   ├── conftest.py                          # Local SparkSession fixture
│   ├── test_transforms.py                   # 10 PySpark + chispa transform tests
│   └── test_validators.py                   # 7 static validator & repo-wide integration tests
├── 02_nb_bronze_ingestion.Notebook/         # OneLake Shortcut CSV -> Bronze Delta + etl_run_log
├── 02_nb_silver_transformation.Notebook/    # ANSI-safe typing + dq_quarantine + etl_run_log
├── 02_nb_gold_star_schema.Notebook/         # Star Schema + grain validation gate + etl_run_log
├── 02_nb_report_builder.Notebook/           # Programmatic PBIR deployment via FabricRestClient
├── 02_nb_workspace_blueprint_exporter.Notebook/ # Workspace, Delta, Direct Lake & notebook inventory
├── 02_sm_contoso_commerce.SemanticModel/    # Hardened Direct Lake TMDL semantic model (14 measures)
├── 02_rp_contoso_commerce_executive.Report/ # 3-page PBIR executive report + ContosoExecutiveTheme
├── lh_contoso_commerce.Lakehouse/           # Lakehouse metadata (dbo default schema)
└── docs/images/                             # Verified report screenshots & social preview
```

---

## Known Limitations & Design Trade-offs

- **External Shortcut Binding:** The SharePoint/OneDrive connection behind `Files/contoso-clean-source` is managed via Fabric workspace Connections and is intentionally decoupled from Git (`SECURITY.md`).
- **`definition.pbir` Connection Sync:** Running `02_nb_report_builder` updates `definition.pbir` with the target workspace's `semanticmodelid` (`byConnection`), which may surface a 1-file outgoing change in Fabric Git Integration until committed or reverted.
- **Slicer `(Blank)` & Same-Name Customers:** In Direct Lake, `Year` slicer dropdowns may surface a `(Blank)` entry if unmatched date keys exist, and `Top 5 Customers Leaderboard` splits customers sharing identical names across countries (e.g., `Mary J Miller` in US vs Canada) when grouped by `customer_name` + `countryfull`.
- **Delivery Row Iteration:** `Avg Delivery Days` evaluates `AVERAGEX`/`DATEDIFF` across `2.35M` rows in VertiPaq Direct Lake; for 100M+ row scale, pre-computing `delivery_days` as a numeric column in Gold would further reduce query latency.

---

## How to Reproduce

### Local / GitHub Codespaces (Lint & Tests)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check . && pytest -v
```

### Microsoft Fabric Workspace
1. Connect a Fabric workspace (`Fabric Trial` / `F2+`) to this repository (`main`) via **Git Integration** and run **Source control → Update all**.
2. Create the OneLake Shortcut `Files/contoso-clean-source` inside `lh_contoso_commerce` pointing to the 8 Contoso CSV files.
3. Run the notebooks sequentially:
   1. `02_nb_bronze_ingestion`
   2. `02_nb_silver_transformation`
   3. `02_nb_gold_star_schema`
   4. `02_nb_report_builder`
   5. `02_nb_workspace_blueprint_exporter`
4. Open `02_rp_contoso_commerce_executive` and click **Refresh**.

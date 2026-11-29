# Contoso Commerce Fabric Shortcut Analytics

[![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-End--to--End%20Analytics-742774?logo=microsoft&logoColor=white)](https://www.microsoft.com/microsoft-fabric)
[![OneLake](https://img.shields.io/badge/OneLake-Shortcut%20Ingestion-0078D4?logo=microsoftazure&logoColor=white)](https://learn.microsoft.com/fabric/onelake/onelake-shortcuts)
[![Power BI](https://img.shields.io/badge/Power%20BI-Direct%20Lake-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![PySpark](https://img.shields.io/badge/PySpark-Medallion%20Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![DAX](https://img.shields.io/badge/DAX-Semantic%20Model-5A5A5A)](https://learn.microsoft.com/dax/)
[![PBIR](https://img.shields.io/badge/PBIR-Report%20Automation-00B7C3)](https://learn.microsoft.com/power-bi/developer/projects/projects-report)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end Microsoft Fabric analytics solution that connects to **modified Contoso CSV source files in SharePoint/OneDrive via a OneLake Shortcut**, processes them through a **Medallion Architecture (Bronze → Silver → Gold)** inside a schemas-enabled Lakehouse, serves a **Direct Lake** star-schema semantic model, and programmatically builds a 3-page **PBIR Executive Power BI Report** and a **self-documenting Solution Inspector** via Fabric REST APIs.

The repository demonstrates the complete engineering workflow from zero-copy shortcut ingestion, `FAILFAST` raw loading, type enforcement, and primary-key uniqueness gates to Direct Lake modeling, programmatic PBIR report engineering, and Git-based version control.

![Executive Overview Dashboard](docs/images/page-1-executive-overview.png)

> [!NOTE]
> The source dataset is based on modified Contoso commerce CSV files stored in SharePoint/OneDrive and accessed via a OneLake shortcut for data engineering, dimensional modeling, PBIR report automation, and portfolio practice.

---

## Project highlights

| Area | Verified implementation |
|---|---|
| Source ingestion | OneLake Shortcut (`Files/contoso-clean-source`) to SharePoint/OneDrive CSV files |
| Source files | 8 CSV files (`currencyexchange`, `customer`, `date`, `orderrows`, `orders`, `product`, `sales`, `store`) |
| Storage | Schemas-enabled Microsoft Fabric Lakehouse (`lh_contoso_commerce`) with Delta tables |
| Medallion layers | 8 Bronze tables, 8 Silver tables, and Gold Star Schema tables |
| Analytical model | 1 fact table (`gold_fact_sales`), 5 dimensions, and 1 measures table |
| Semantic layer | Direct Lake semantic model (`02_sm_contoso_commerce`) with 7 reusable DAX measures |
| Date modeling | Active `order_date_key` and inactive `delivery_date_key` relationships |
| Business report | 3 Power BI pages: `Executive Overview`, `Products & Margin`, `Stores & Customers` |
| Report definition | PBIR JSON (`1280 × 720` canvas) with custom theme, `TopN` filters, and synced slicers |
| Automation | Python, PBIR JSON, Semantic Link (`sempy`), and Microsoft Fabric REST APIs |
| Self-documentation | Dedicated `02_nb_workspace_blueprint_exporter` notebook extracting workspace, model & ETL metadata |
| Verified business totals | `$2.30bn` Net Sales, `$2.44bn` Gross Sales, `$1.28bn` Margin (`55.89%`), `980,666` Orders, `7,384,887` Units Sold |

---

## Why this repository is different

This is not a static Power BI file built manually in Desktop.

The solution treats **zero-copy ingestion, data-quality gates, star-schema modeling, programmatic PBIR report design, and metadata inspection** as a single version-controlled engineering system inside Microsoft Fabric.

The repository is relevant to:

- **Data engineers** reviewing OneLake shortcuts, `FAILFAST` ingestion, PySpark cleaning, deduplication, and Delta table lineage.
- **Analytics engineers** examining Silver-to-Gold dimensional modeling, window-based customer history deduplication, and primary-key uniqueness checks.
- **Power BI developers** working with Direct Lake, inactive role-playing date relationships, custom theme JSON, `cardVisual`, and PBIR report automation.
- **Solution architects** evaluating workspace naming conventions, schemas-enabled Lakehouses, REST API deployment, and native Fabric Git integration.
- **Recruiters and technical reviewers** looking for reproducible, code-first Microsoft Fabric engineering rather than manual drag-and-drop artifacts.

---

## Business outcomes

The solution supports:

- executive tracking of Gross Sales, Net Sales, Total Cost, Margin, Margin %, Orders, and Units Sold;
- annual revenue and profitability trajectory alongside multi-year monthly seasonality;
- Top 5 category, brand, market, store, product, and customer rankings without cluttered scrollbars;
- Top 8 subcategory revenue-versus-margin efficiency analysis;
- weekly revenue cadence and customer demographic segmentation;
- automated workspace inspection for governance and documentation.

---

## Source ingestion and data quality

Source files remain in SharePoint/OneDrive and are exposed inside `lh_contoso_commerce` under `Files/contoso-clean-source` via a **OneLake Shortcut** (no manual CSV upload or duplicated raw file copies).

### Source inventory (`8` expected CSV files)

| Source file | Bronze table | Silver table |
|---|---|---|
| `currencyexchange.csv` | `bronze_currencyexchange` | `silver_currencyexchange` |
| `customer.csv` | `bronze_customer` | `silver_customer` |
| `date.csv` | `bronze_date` | `silver_date` |
| `orderrows.csv` | `bronze_orderrows` | `silver_orderrows` |
| `orders.csv` | `bronze_orders` | `silver_orders` |
| `product.csv` | `bronze_product` | `silver_product` |
| `sales.csv` | `bronze_sales` | `silver_sales` |
| `store.csv` | `bronze_store` | `silver_store` |

### Validation controls across layers

The Medallion notebooks enforce progressive quality gates:

- **Bronze (`02_nb_bronze_ingestion`)**:
  - `FAILFAST` CSV read mode with `inferSchema=false` to capture raw values without silent schema drift;
  - regex-based `snake_case` column normalization;
  - lineage metadata (`_source_file`, `_source_path`, `_ingested_at_utc`);
  - completeness assertion verifying all `8/8` expected files were loaded.
- **Silver (`02_nb_silver_transformation`)**:
  - whitespace trimming and unified null normalization (`""`, `"null"`, `"none"`, `"n/a"`, `"na"` → `NULL`);
  - explicit physical typing (`DATE`, `BIGINT`, `INT`, `DECIMAL(18,4)`);
  - full business-column deduplication (`dropDuplicates`) with removed-duplicate tracking;
  - row-count sanity gate verifying `target_row_count <= source_row_count` and `"SUCCESS"` status across all tables;
  - audit metadata (`_silver_processed_at_utc`, `_silver_source_table`).
- **Gold (`02_nb_gold_star_schema`)**:
  - Silver schema and nullability inventory prior to dimensional build;
  - multi-format date parsing (`yyyy-MM-dd`, `M/d/yyyy`, `MM/dd/yyyy`) and coordinate casting (`DECIMAL(10,6)`);
  - window-function deduplication (`row_number()` partitioned by `customerkey`, ordered by `start_date DESC`, `end_date DESC`);
  - `require_unique_key` gate failing the run if any dimension primary key contains `NULL` or duplicate values;
  - Gold audit timestamp (`_gold_processed_at_utc`).

> [!IMPORTANT]
> Any missing source file in Bronze, row-count anomaly in Silver, or null/duplicate primary key in Gold raises a `RuntimeError` and halts downstream execution.

---

## Dimensional star schema

The Gold layer implements a classic star schema with one fact table, five conformed dimensions, and a dedicated measures container.

```mermaid
flowchart LR
    Date["gold_dim_date"]
    Product["gold_dim_product"]
    Store["gold_dim_store"]
    Customer["gold_dim_customer"]
    Currency["gold_dim_currency"]
    Sales["gold_fact_sales"]

    Date -->|order_date_key| Sales
    Date -.->|delivery_date_key inactive| Sales
    Product -->|productkey| Sales
    Store -->|storekey| Sales
    Customer -->|customerkey| Sales
    Currency -->|currency_code| Sales
```

### Semantic model relationships (`02_sm_contoso_commerce`)

| From table | From column | To table | To column | Multiplicity | Active |
|---|---|---|---|---|:---:|
| `gold_fact_sales` | `customerkey` | `gold_dim_customer` | `customerkey` | `m:1` | Yes |
| `gold_fact_sales` | `productkey` | `gold_dim_product` | `productkey` | `m:1` | Yes |
| `gold_fact_sales` | `storekey` | `gold_dim_store` | `storekey` | `m:1` | Yes |
| `gold_fact_sales` | `currency_code` | `gold_dim_currency` | `currency_code` | `m:1` | Yes |
| `gold_fact_sales` | `order_date_key` | `gold_dim_date` | `datekey` | `m:1` | Yes |
| `gold_fact_sales` | `delivery_date_key` | `gold_dim_date` | `datekey` | `m:1` | No |

---

## Solution architecture

```mermaid
flowchart LR
    A["SharePoint / OneDrive<br/>8 Contoso CSV Files"] --> B["OneLake Shortcut<br/>Files/contoso-clean-source"]
    B --> C["02_nb_bronze_ingestion<br/>PySpark Raw Delta"]
    C --> D["02_nb_silver_transformation<br/>Cleansing, Typing & Dedup"]
    D --> E["02_nb_gold_star_schema<br/>Star Schema & PK Gates"]
    E --> F["lh_contoso_commerce<br/>Schemas-Enabled Lakehouse"]
    F -->|Direct Lake| G["02_sm_contoso_commerce<br/>Semantic Model"]
    G --> H["02_rp_contoso_commerce_executive<br/>3-Page PBIR Report"]

    I["02_nb_report_builder<br/>PBIR + Theme JSON"] -->|Fabric REST API| H
    J["02_nb_workspace_blueprint_exporter<br/>API + sempy"] -.->|Audits & Extracts| F
    J -.->|Audits & Extracts| G
    J -.->|Audits & Extracts| C
    J -.->|Audits & Extracts| D
    J -.->|Audits & Extracts| E
```

---

## Microsoft Fabric implementation

The workspace (`02_ws_contoso_commerce_shortcut_dev`) contains the following core Fabric items:

1. `lh_contoso_commerce.Lakehouse` *(with Lakehouse Schemas enabled + SQL Analytics Endpoint)*
2. `02_nb_bronze_ingestion.Notebook`
3. `02_nb_silver_transformation.Notebook`
4. `02_nb_gold_star_schema.Notebook`
5. `02_sm_contoso_commerce.SemanticModel`
6. `02_nb_report_builder.Notebook`
7. `02_rp_contoso_commerce_executive.Report`
8. `02_nb_workspace_blueprint_exporter.Notebook`

### Execution sequence

```text
OneLake Shortcut (SharePoint / OneDrive)
   ↓
02_nb_bronze_ingestion
   ↓
02_nb_silver_transformation
   ↓
02_nb_gold_star_schema
   ↓
02_sm_contoso_commerce (Direct Lake)
   ↓
02_nb_report_builder → 02_rp_contoso_commerce_executive
```

### Explicit type enforcement (`02_nb_silver_transformation`)

CSV files carry no physical schema. The Silver notebook enforces an explicit type contract before dimensional modeling:

| Column category | Target Spark / Delta type |
|---|---|
| Surrogate & foreign keys (`*key`) | `BIGINT` (`long`) |
| Calendar & quantity integers | `INT` (`integer`) |
| Dates (`date`, `orderdate`, `deliverydate`, `shipdate`, `opendate`, `closedate`, `birthdate`) | `DATE` (`yyyy-MM-dd`) |
| Financial amounts, rates, weights & dimensions | `DECIMAL(18,4)` |
| Customer coordinates (Gold) | `DECIMAL(10,6)` |
| Descriptive attributes | `STRING` (trimmed, normalized nulls) |

---

## Direct Lake semantic model

`02_sm_contoso_commerce` runs in **Direct Lake** mode directly over the Gold Delta tables stored in OneLake (`Entity` partitions across all 7 tables), eliminating import duplication while keeping Power BI interactive performance.

### Core DAX measures (`gold_measures`)

| Measure | DAX Expression |
|---|---|
| **Gross Sales** | `SUM(gold_fact_sales[gross_sales_amount])` |
| **Net Sales** | `SUM(gold_fact_sales[net_sales_amount])` |
| **Total Cost** | `SUM(gold_fact_sales[cost_amount])` |
| **Margin** | `SUM(gold_fact_sales[margin_amount])` |
| **Margin %** | `DIVIDE([Margin], [Net Sales])` |
| **Orders** | `DISTINCTCOUNT(gold_fact_sales[orderkey])` |
| **Units Sold** | `SUM(gold_fact_sales[quantity])` |

---

## Executive Power BI report (`02_rp_contoso_commerce_executive`)

`02_rp_contoso_commerce_executive` is a **3-page PBIR report** connected to `02_sm_contoso_commerce` and generated completely from Python (`02_nb_report_builder`).

### Design specifications

- **Canvas**: `1280 × 720`, `FitToPage`
- **Custom Theme**: `ContosoExecutiveTheme.json` (Midnight Navy header `#0F172A`, Electric Sapphire accent `#2563EB`, rounded `10px` cards, subtle outer shadows, styled `tableEx` headers)
- **Navigation & UX**: built-in `pageNavigator` pills, synchronized dropdown slicers (`syncGroup`), `ClearAllSlicers` reset button, and `TopN` visual filters (`Top 5` / `Top 8`) to eliminate visual scrollbars

### Report pages

1. **Executive Overview** (`pg_exec_overview`):
   - 5 KPI cards (*Net Sales*, *Gross Sales*, *Margin*, *Margin %*, *Orders*)
   - Annual Net Sales & Margin % combo trend (`2016–2024`)
   - Top 5 Categories by Net Sales & Margin, Top 5 Store Markets, Orders Share by Currency, and Monthly Seasonality (Top 5 Years)
2. **Products & Margin** (`pg_products_margin`):
   - 5 KPI cards (*Gross Sales*, *Net Sales*, *Total Cost*, *Margin*, *Margin %*)
   - Top 5 Brands by Net Sales & Margin, Top 8 Subcategories (Net Sales vs Margin %), Top 5 Categories by Units Sold, and Top 5 Products Leaderboard
3. **Stores & Customers** (`pg_stores_customers`):
   - 5 KPI cards (*Net Sales*, *Orders*, *Units Sold*, *Margin*, *Margin %*)
   - Top 5 Stores by Net Sales & Margin, Net Sales by Day of Week, Top 5 Customer Occupations, Orders by Customer Continent, and Top 5 Customers Leaderboard

![Products and Margin](docs/images/page-2-products-margin.png)

![Stores and Customers](docs/images/page-3-stores-customers.png)

---

## PBIR & Fabric REST API automation

`02_nb_report_builder` treats the Power BI report as versioned infrastructure-as-code rather than manual UI edits.

### Deployment workflow

```text
Resolve workspace & semantic model IDs
        ↓
Build custom Theme JSON & 3 PBIR pages in memory
        ↓
Encode all PBIR parts as InlineBase64
        ↓
Check if report exists (Create vs Update Definition)
        ↓
POST /reports or /updateDefinition?updateMetadata=True
        ↓
Poll Long-Running Operation (LRO) until Succeeded
        ↓
Output direct Power BI report URL
```

### API operations used

```text
GET  /v1/workspaces/{workspaceId}/reports
POST /v1/workspaces/{workspaceId}/reports
POST /v1/workspaces/{workspaceId}/reports/{reportId}/updateDefinition?updateMetadata=True
GET  /v1/operations/{operationId}
```

Authentication is handled natively inside the Fabric runtime via `sempy.fabric.FabricRestClient()` with no hardcoded credentials or client secrets.

---

## Automated solution inspector (`02_nb_workspace_blueprint_exporter`)

To support governance and repeatable documentation, `02_nb_workspace_blueprint_exporter` programmatically inspects the live workspace and extracts:

- all Fabric workspace items, IDs, and descriptions;
- OneLake shortcut and Lakehouse metadata;
- Direct Lake storage modes and star-schema relationships via `sempy.fabric`;
- decoded `.ipynb` cell contents of all ETL notebooks (`02_nb_bronze_ingestion`, `02_nb_silver_transformation`, `02_nb_gold_star_schema`) via `getDefinition?format=ipynb`.

---

## Verified business results

The following totals are reconciled across the Gold star schema, Direct Lake semantic model, and executive Power BI report:

| Metric | Verified result |
|---|---:|
| Gross Sales | `$2,443,569,542.28` (`$2.44bn`) |
| Net Sales | `$2,298,959,220.81` (`$2.30bn`) |
| Total Cost | `$1,013,993,459.63` (`$1.01bn`) |
| Margin | `$1,284,965,761.17` (`$1.28bn`) |
| Margin % | `55.89%` |
| Orders | `980,666` (`981K`) |
| Units Sold | `7,384,887` (`7M`) |

---

## Engineering practices

| Practice | Implementation |
|---|---|
| Zero-copy source access | OneLake Shortcut points directly to SharePoint/OneDrive CSV files |
| Schema-on-read safety | Bronze uses `FAILFAST` + `inferSchema=false` and preserves lineage columns |
| Explicit data contract | Silver enforces trimming, null standardization, casting, and deduplication |
| Fail-fast quality gates | File-count assertions, row-count sanity checks, and `require_unique_key` PK validation |
| Separation of concerns | Ingestion, transformation, modeling, report generation, and inspection are isolated |
| Direct Lake modeling | Zero data duplication between OneLake Delta tables and Power BI |
| Report-as-code | Entire 3-page PBIR report and theme are generated idempotently via REST API |
| Secure execution | Uses native Fabric session authentication without embedded secrets |
| Version control | Fabric artifacts are tracked via native Git integration |

---

## Repository structure

```text
.
├── 02_nb_bronze_ingestion.Notebook/
├── 02_nb_silver_transformation.Notebook/
├── 02_nb_gold_star_schema.Notebook/
├── 02_nb_report_builder.Notebook/
├── 02_nb_workspace_blueprint_exporter.Notebook/
├── 02_rp_contoso_commerce_executive.Report/
├── 02_sm_contoso_commerce.SemanticModel/
├── lh_contoso_commerce.Lakehouse/
├── docs/
│   └── images/
│       ├── 01_fabric_workspace.png
│       ├── 02_semantic_model_diagram.png
│       ├── page-1-executive-overview.png
│       ├── page-2-products-margin.png
│       └── page-3-stores-customers.png
├── .gitignore
├── LICENSE
└── README.md
```

---

## Reproduction workflow

1. Create a Microsoft Fabric workspace with a **schemas-enabled Lakehouse** (`lh_contoso_commerce`).
2. Configure a **OneLake Shortcut** under `Files/contoso-clean-source` pointing to the SharePoint/OneDrive folder containing the 8 Contoso CSV files.
3. Sync or import the Fabric items from this repository via **Git integration**.
4. Attach `lh_contoso_commerce` and execute the ETL notebooks sequentially:
   1. `02_nb_bronze_ingestion`
   2. `02_nb_silver_transformation`
   3. `02_nb_gold_star_schema`
5. Verify relationships and Direct Lake framing in `02_sm_contoso_commerce`.
6. Run `02_nb_report_builder` to create or update `02_rp_contoso_commerce_executive`.
7. Optionally run `02_nb_workspace_blueprint_exporter` to export a fresh metadata and code snapshot.

---

## Operational considerations

- Schemas-enabled Lakehouses do not support the legacy Fabric REST `/lakehouses/{id}/tables` endpoint; table inspection should use Spark SQL or the SQL Analytics Endpoint.
- `OneLake` shortcut listing via REST API requires sufficient caller API scopes (`InsufficientScopes` on restricted notebook tokens).
- CSV files do not preserve physical data types, making the `Bronze → Silver typing → Gold PK gate` sequence mandatory.
- PBIR report updates are asynchronous; automation scripts must poll the Fabric LRO status until completion.
- OneLake data, SharePoint/OneDrive shortcut connections, and environment credentials are not stored in Git and must be reconfigured when deploying to a new workspace.

---

## Limitations

- Developed on **Microsoft Fabric Trial** capacity.
- Automated scheduling via a **Fabric Data Pipeline** is not yet configured (notebooks currently run sequentially).
- The inactive `delivery_date_key` relationship is modeled in `02_sm_contoso_commerce`, while `USERELATIONSHIP` delivery-date DAX measures are reserved for a future iteration.
- Technical audit columns (`_gold_processed_at_utc`) and surrogate keys remain visible in the semantic model pending final model-hygiene cleanup.
- Git integration stores supported item definitions only, not Delta table data or external shortcut credentials.

---

## Skills demonstrated

- Microsoft Fabric, OneLake Shortcuts, and Schemas-enabled Lakehouse
- Medallion Architecture (Bronze / Silver / Gold) with Delta Lake
- PySpark data cleansing, window deduplication, and quality gates
- Direct Lake semantic modeling and inactive relationships
- DAX measures and star-schema design
- Power BI PBIR JSON and custom Theme engineering
- Microsoft Fabric REST APIs and `sempy` (`Semantic Link`)
- Native Fabric Git integration and technical documentation

---

## License

This project is licensed under the [MIT License](LICENSE).

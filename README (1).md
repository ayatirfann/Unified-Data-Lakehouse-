# Unified Data Lakehouse

**A Databricks medallion lakehouse that merges an acquired company's raw, messy data into its parent company's analytics model, with both full and incremental loads, on Delta Lake.**

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-MERGE_%7C_CDF-00ADD4?logo=delta&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Spark_SQL-E25A1C?logo=apachespark&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-fmcg-1B3139)
![AWS S3](https://img.shields.io/badge/AWS-S3-569A31?logo=amazons3&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Bronze_%E2%86%92_Silver_%E2%86%92_Gold-8E44AD)

---

## The business problem

An FMCG **parent company** has acquired **Sports Bar**, a sports-nutrition brand in India (energy bars, protein bars, granola, recovery dairy, electrolyte mixes). The parent already reports from a curated gold data model. Sports Bar's data arrives as raw CSV files with:

- duplicate records
- misspelt cities and product names
- inconsistent capitalisation
- several different date formats in one column
- non-numeric IDs and negative prices
- a **daily** order grain, where the parent reports **monthly**

This project builds the pipeline that **cleans the acquired company's data, conforms it to the parent's data model, and merges it into the parent's gold tables**, so the combined business can be analysed from one source of truth.

---

## Contents

- [Highlights](#highlights)
- [Architecture](#architecture)
- [Data model](#data-model)
- [Pipeline walkthrough](#pipeline-walkthrough)
- [Full vs incremental loading](#full-vs-incremental-loading)
- [Data quality rules](#data-quality-rules)
- [Repository layout](#repository-layout)
- [Getting started](#getting-started)
- [Limitations and next steps](#limitations-and-next-steps)

---

## Highlights

- **Medallion architecture** in Unity Catalog. Raw data lands in `bronze`, cleaned and conformed data in `silver`, and business-ready tables in `gold`, all inside one `fmcg` catalog.
- **Post-acquisition data integration.** The child company's tables are reshaped to the parent's schema (column names, attributes, grain) and **upserted into the parent's gold tables with Delta `MERGE`**.
- **Full *and* incremental fact loads.** The incremental pipeline processes only newly arrived files through staging tables, then recomputes **only the affected months** in the parent's monthly fact.
- **Grain alignment.** Daily orders are rolled up to the parent's monthly grain (`month start × product × customer`).
- **File-level lineage.** Every bronze row records its source file name, file size and read timestamp, from Databricks' `_metadata` column.
- **Landing → processed file movement.** Files are moved out of the landing zone once ingested, so no file is loaded twice.
- **Change Data Feed** enabled on every Delta table, ready for downstream incremental consumers.
- **Deterministic product keys.** `product_code` is a SHA-256 hash of the product name, giving the same key for the same product on every run.

---

## Architecture

```mermaid
flowchart LR
    S3[("AWS S3<br/>sportsbar-dp-ayu<br/>customers / products /<br/>gross_price / orders")]

    subgraph UC["Unity Catalog: fmcg"]
        direction LR
        B[("bronze<br/>raw Delta tables<br/>+ file metadata")]
        SV[("silver<br/>cleaned and conformed")]
        subgraph G["gold"]
            CG[("child gold<br/>sb_dim_* / sb_fact_orders")]
            PG[("parent gold<br/>dim_customers · dim_products<br/>dim_gross_price · dim_date<br/>fact_orders")]
        end
    end

    S3 -->|read CSV| B -->|clean, dedupe,<br/>standardise| SV -->|select business<br/>columns| CG -->|"Delta MERGE<br/>(upsert, monthly grain)"| PG
    PG --> BI["Analytics / BI<br/>on one unified model"]
```

### Medallion layers

| Layer | Schema | Contents | Write mode |
|---|---|---|---|
| **Bronze** | `fmcg.bronze` | Source CSVs exactly as read, plus `read_timestamp`, `file_name` and `file_size` | Overwrite for dimensions; **append** for orders |
| **Silver** | `fmcg.silver` | Deduplicated, cleaned and standardised data, aligned to the parent's naming | Overwrite for dimensions; **MERGE** for orders |
| **Gold (child)** | `fmcg.gold.sb_*` | Sports Bar's business-ready dimensions and daily fact | Overwrite / **MERGE** |
| **Gold (parent)** | `fmcg.gold.dim_*`, `fact_orders` | The unified model the business reports from | **MERGE** (upsert) |

---

## Data model

The parent's gold layer is a star schema at **monthly** grain:

```mermaid
erDiagram
    dim_date        ||--o{ fact_orders : "month"
    dim_customers   ||--o{ fact_orders : "customer_code"
    dim_products    ||--o{ fact_orders : "product_code"
    dim_products    ||--o{ dim_gross_price : "product_code"

    fact_orders {
        date date "month start"
        string product_code FK
        string customer_code FK
        long sold_quantity
    }
    dim_customers {
        string customer_code PK
        string customer "name-city"
        string market
        string platform
        string channel
    }
    dim_products {
        string product_code PK "sha2(product name)"
        string division
        string category
        string product
        string variant
    }
    dim_gross_price {
        string product_code FK
        double price_inr
        string year
    }
    dim_date {
        int date_key PK "yyyyMM"
        date month_start_date
        int year
        string month_name
        string quarter
        string year_quarter
    }
```

| Table | Grain | Built by |
|---|---|---|
| `dim_date` | One row per month (Jan 2024 – Dec 2025) | `1_setup/dim_date_table_creation.py` |
| `dim_customers` | One row per customer | `1_customer_data_processing.py` (merged in) |
| `dim_products` | One row per product | `2_products_data_processing.py` (merged in) |
| `dim_gross_price` | One price per product per year | `3_pricing_data_processing.py` (merged in) |
| `fact_orders` | Month × product × customer | `1_full_load_fact.py` / `2_incremental_load_fact.py` (merged in) |

---

## Pipeline walkthrough

### 1. Setup

| Notebook | What it does |
|---|---|
| `setup_catalogs.py` | Creates the `fmcg` catalog and its `bronze`, `silver` and `gold` schemas |
| `dim_date_table_creation.py` | Generates a **monthly** date dimension with `sequence(...)` and adds a `yyyyMM` surrogate key, month and quarter labels |

### 2. Dimensions

Each dimension notebook follows the same path: **S3 → bronze → silver → child gold → MERGE into parent gold.**

**Customers** (`1_customer_data_processing.py`)
- Drops duplicate `customer_id`s and trims whitespace from names.
- Fixes city typos with a mapping (`Bengaluruu` → `Bengaluru`, `Hyderbad` → `Hyderabad`, `NewDheli` → `New Delhi`, …) and allows only the three valid cities.
- Fills missing cities from a business-confirmed correction table.
- Title-cases customer names with `initcap`.
- Conforms to the parent model: builds `customer` as `Name-City` and adds `market = India`, `platform = Sports Bar` and `channel = Acquisition`.
- Upserts into `dim_customers` on `customer_code`.

**Products** (`2_products_data_processing.py`)
- Drops duplicate `product_id`s, title-cases categories and fixes the `Protien` → `Protein` misspelling.
- Derives the parent's **`division`** from category (for example, Energy Bars and Protein Bars → Nutrition Bars), and extracts the **`variant`** from the product name.
- Creates a deterministic **`product_code = sha2(product_name, 256)`**.
- Replaces invalid (non-numeric) `product_id`s with the fallback `999999`, so fact rows aren't lost.
- Upserts into `dim_products` on `product_code`.

**Gross price** (`3_pricing_data_processing.py`)
- Parses a `month` column that arrives in **4 different date formats**, using `try_to_date` + `coalesce`.
- Validates `gross_price`: numeric values are kept, negatives are made positive, and anything non-numeric becomes 0.
- Picks one price per product per year with a window function: the **latest non-zero price** in that year.
- Upserts into `dim_gross_price` as `price_inr`.

### 3. Facts

**Orders** (`1_full_load_fact.py` and `2_incremental_load_fact.py`)
- Reads new files from `orders/landing/`, appends them to bronze, then **moves them to `orders/processed/`**.
- Cleans:
  - drops rows with no quantity
  - replaces non-numeric customer IDs with `999999`
  - strips weekday names from dates ("Tuesday, July 01, 2025" → "July 01, 2025")
  - parses 4 date formats
  - removes duplicates
- Looks up `product_code` from the silver products table.
- **MERGEs** into silver and into the child gold fact `sb_fact_orders` (daily grain).
- **Aggregates to monthly grain** and MERGEs into the parent's `fact_orders`.

---

## Full vs incremental loading

```mermaid
flowchart TB
    L[/"new CSVs in<br/>orders/landing/"/] --> BR["append to bronze.orders"]
    BR --> MV["move files →<br/>orders/processed/"]

    BR -->|full load| SF["clean all bronze rows"]
    BR -->|incremental| ST["bronze.staging_orders<br/>(only the new files)"] --> SI["clean staged rows"]

    SF --> M1["MERGE → silver.orders<br/>MERGE → gold.sb_fact_orders"]
    SI --> M2["MERGE → silver.orders<br/>+ silver.staging_orders"] --> M3["MERGE → gold.sb_fact_orders"]

    M1 --> AGG1["aggregate ALL months<br/>to monthly grain"]
    M3 --> MON["find months touched<br/>by the new data"] --> AGG2["re-aggregate ONLY<br/>those months"]

    AGG1 --> P[("MERGE → gold.fact_orders<br/>(parent)")]
    AGG2 --> P
    AGG2 --> CL["drop staging tables"]
```

| | Full load | Incremental load |
|---|---|---|
| **Input** | Every row in bronze | Only the files that just arrived, isolated in a **staging table** |
| **Silver / child gold** | MERGE all rows | MERGE only the new rows |
| **Parent monthly fact** | Re-aggregate every month | Find the **months touched** by the new data, re-aggregate just those from the full daily table, and MERGE them |
| **Cleanup** | — | Staging tables dropped |

The incremental load re-aggregates whole months, not just the new rows. A monthly total has to include every day of the month, so recomputing the affected month from the complete daily table keeps `fact_orders` correct even when a month's data arrives over several runs.

`MERGE` makes every load **idempotent**: rows matched on their business keys are updated and new ones are inserted, so re-running a load doesn't create duplicates.

---

## Data quality rules

| Issue in source | Rule applied | Table |
|---|---|---|
| Duplicate records | `dropDuplicates` on the business key | customers, products, orders |
| Leading/trailing spaces, mixed case | `trim` + `initcap` | customers, products |
| Misspelt cities | Mapping to valid cities; anything else → null | customers |
| Missing cities | Filled from a business-confirmed correction table | customers |
| `Protien` misspelling | Regex replace → `Protein` (product name and category) | products |
| Non-numeric product IDs | Fallback `999999`, so fact rows aren't dropped | products |
| Dates in 4 different formats | `coalesce(try_to_date(...))` across all formats | gross price, orders |
| Weekday prefix in dates | Regex strips `"Tuesday, "` before parsing | orders |
| Negative prices | Absolute value | gross price |
| Non-numeric prices | Set to 0; zero prices are ranked last when choosing the yearly price | gross price |
| Missing order quantity | Row dropped | orders |
| Non-numeric customer IDs | Fallback `999999` | orders |
| Daily vs monthly grain | Aggregated with `trunc(date, 'MM')` before merging into the parent | orders |

---

## Repository layout

```
conslidated_pipeline/
├── 1_setup/
│   ├── setup_catalogs.py                  # fmcg catalog + bronze/silver/gold schemas
│   └── dim_date_table_creation.py         # monthly date dimension
├── 2_dimension_data_processing/
│   ├── 1_customer_data_processing.py      # customers → dim_customers
│   ├── 2_products_data_processing.py      # products  → dim_products
│   └── 3_pricing_data_processing.py       # gross_price → dim_gross_price
└── 3_fact_data_processing/
    ├── 1_full_load_fact.py                # orders: full load → fact_orders
    └── 2_incremental_load_fact.py         # orders: incremental load → fact_orders
conslidated_pipeline.zip                   # the same notebooks as a Databricks export
```

The `.py` files are **Databricks notebooks in source format**: cells are separated by `# COMMAND ----------`, and Markdown and SQL cells are prefixed with `# MAGIC`.

---

## Getting started

### Prerequisites

- A **Databricks workspace with Unity Catalog** and permission to create catalogs.
- An **external location / storage credential** with read and write access to the S3 bucket (`s3://sportsbar-dp-ayu/`). The orders notebooks also move files between `landing/` and `processed/`.
- The **parent company's gold tables** already in place: `fmcg.gold.dim_customers`, `dim_products`, `dim_gross_price` and `fact_orders`. The pipeline merges *into* these tables; it doesn't create them.
- A **`utilities` notebook** in your workspace that defines the schema names the notebooks expect. For example:
  ```python
  bronze_schema = "bronze"
  silver_schema = "silver"
  gold_schema   = "gold"
  ```
  Update the `%run` path at the top of each notebook to point to it.

### Import

Import `conslidated_pipeline.zip` into your workspace (**Workspace → Import**), or connect this repository with **Databricks Git folders**.

### Run order

| Step | Notebook | Run |
|---|---|---|
| 1 | `1_setup/setup_catalogs.py` | Once |
| 2 | `1_setup/dim_date_table_creation.py` | Once (or to extend the calendar) |
| 3 | `2_dimension_data_processing/1_customer_data_processing.py` | Per dimension refresh |
| 4 | `2_dimension_data_processing/2_products_data_processing.py` | Per dimension refresh. **Before pricing and orders**, which look up `product_code` from silver products |
| 5 | `2_dimension_data_processing/3_pricing_data_processing.py` | Per dimension refresh |
| 6 | `3_fact_data_processing/1_full_load_fact.py` | Initial / historical load |
| 7 | `3_fact_data_processing/2_incremental_load_fact.py` | Each time new order files land in `orders/landing/` |

Each notebook takes two widgets: **`catalog`** (default `fmcg`) and **`data_source`** (for example `customers`, `products`, `gross_price` or `orders`).

---

## Limitations and next steps

- [ ] **Orchestration.** Chain the notebooks in a Databricks Workflow (Job), with the incremental load triggered on file arrival in `orders/landing/`.
- [ ] **Configuration.** Move the S3 bucket and the static mappings (city fixes, category → division) out of the notebooks into config or reference tables.
- [ ] **Data quality checks.** Turn the notebooks' manual sanity checks into automated expectations that fail the run (for example duplicate keys, unparsed dates, unmatched products).
- [ ] **Auto Loader / Structured Streaming** for incremental ingestion, replacing manual file moves.
- [ ] **Dashboards.** Build reporting on the unified `fact_orders` (for example Databricks SQL dashboards or Power BI).

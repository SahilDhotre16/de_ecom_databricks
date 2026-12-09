# E-commerce Data Engineering Pipeline — Databricks + PySpark + dbt

An end-to-end e-commerce data engineering project that ingests six CSV datasets, processes them through a **Bronze–Silver–Gold medallion architecture**, and publishes analytics-ready tables in Databricks. The project uses **Databricks, Unity Catalog, Delta Lake, Auto Loader, PySpark, SQL, dbt Core, Git, and GitHub**.

The project demonstrates batch file ingestion, data cleansing, standardization, dimensional and fact modelling, data marts, data lineage, and deployment across development and deployment catalogs.

## Architecture

## Architecture

```mermaid
## Architecture

```mermaid
flowchart LR

    subgraph SOURCE["SOURCE DATA"]
        direction TB
        A["6 E-commerce CSV Files"]
        B["Databricks Volume"]
        A --> B
    end

    subgraph BRONZE["BRONZE LAYER"]
        direction TB
        C["Auto Loader"]
        D["6 Raw Delta Tables"]
        C --> D
    end

    subgraph SILVER["SILVER LAYER"]
        direction TB
        E["PySpark Transformations<br/>Cleaning and Standardization"]
        F["6 Cleaned Delta Tables"]
        E --> F
    end

    subgraph GOLD["GOLD LAYER"]
        direction TB
        G["PySpark Data Modelling"]
        H["3 Dimension Tables"]
        I["3 Fact Tables"]
        J["Sales Mart"]
        K["Customer Mart"]

        G --> H
        G --> I
        H --> J
        I --> J
        H --> K
        I --> K
    end

    B --> C
    D --> E
    F --> G

    subgraph DELIVERY["DEVELOPMENT & DEPLOYMENT"]
        direction LR
        L["GitHub"]
        M["CI/CD"]
        N["dbt Core<br/>20 Models and 20 Sources"]
        O["Deployment Catalog"]

        L --> M --> N --> O
    end
```

**Supporting technologies:** Databricks Unity Catalog, Delta Lake, dbt Core, GitHub and CI/CD.
```

**Supporting tools:** dbt Core for source definitions and SQL models; GitHub for version control and CI/CD deployment.

The PySpark notebooks implement the data transformations. The dbt project registers existing Databricks tables as sources and provides SQL models and environment-specific deployment configuration; the dbt pass-through models do not replace the PySpark transformation logic.

## Technology Stack

- **Data platform:** Databricks Free Edition
- **Catalog and governance:** Unity Catalog
- **Storage format:** Delta Lake
- **File ingestion:** Databricks Auto Loader
- **Transformation:** PySpark and SQL
- **Data modelling:** Medallion Architecture, dimensions, facts, and data marts
- **Transformation management and documentation:** dbt Core, `dbt-databricks`
- **Source data format:** CSV
- **Version control and collaboration:** Git and GitHub
- **Local development:** Python, `uv`, and Visual Studio Code

## Dataset

The project uses six e-commerce CSV datasets. Together, the files contain approximately **926,820 source records**.

| Source dataset | Rows |
|---|---:|
| Users | 100,000 |
| Products | 29,120 |
| Orders | 125,226 |
| Order items | 181,759 |
| Inventory items | 490,705 |
| Distribution centers | 10 |
| **Total** | **926,820** |

The source files are stored in a Databricks Volume and ingested into managed Delta tables. The CSV files and runtime metadata are not stored in this Git repository.

## Medallion Architecture

### 1. Bronze Layer

The Bronze layer stores raw ingested data as Delta tables. Auto Loader is used to incrementally discover and ingest files from the source volume. Schema information and streaming checkpoints are maintained in dedicated metadata locations so ingestion can track file-processing progress.

**Tables**
- `users_raw`
- `products_raw`
- `orders_raw`
- `order_items_raw`
- `inventory_items_raw`
- `distribution_centers_raw`

### 2. Silver Layer

The Silver layer applies PySpark data preparation and standardization, including:

- Casting source columns into appropriate data types.
- Trimming text fields and standardizing email values.
- Standardizing categorical values, including gender and missing brand values.
- Creating a customer `full_name` field.
- Checking identifiers, duplicates, nulls, and rescued records.
- Retaining legitimate null values, such as timestamps for orders that have not reached a later fulfilment status and `sold_at` for inventory items that have not been sold.

**Tables**
- `silver_users`
- `silver_products`
- `silver_orders`
- `silver_order_items`
- `silver_inventory_items`
- `silver_distribution_centers`

### 3. Gold Layer

The Gold layer contains curated dimensional, fact, and analytical tables for downstream reporting and analysis.

**Dimension tables**
- `dim_users`
- `dim_products`
- `dim_distribution_centers`

**Fact tables**
- `fact_orders`
- `fact_order_items`
- `fact_inventory_items`

**Data marts**
- `sales_mart` — an order-item-level analytical dataset enriched with customer and product attributes.
- `customer_mart` — a customer-level dataset with aggregated order and item metrics.

## Databricks Notebooks

Five notebooks implement the main pipeline stages:

| Notebook area | Responsibility |
|---|---|
| Bronze source setup | Defines and prepares the source-file locations and ingestion metadata. |
| Bronze ingestion | Ingests the six CSV datasets with Auto Loader into Bronze Delta tables. |
| Silver transformations | Cleans, casts, standardizes, and validates source data. |
| Gold dimensions and facts | Builds the customer, product, and distribution-centre dimensions and the order, order-item, and inventory facts. |
| Gold data marts | Builds the sales and customer data marts. |

The notebooks are stored under `ecom_databricks_project/notebooks/ecom_lakehouse/` in this repository.

## dbt Project

The dbt project provides a SQL-based project structure around the existing Databricks tables.

- `sources.yml` registers the existing Bronze, Silver, and Gold tables as dbt sources.
- SQL model files use `source()` to reference the registered Databricks tables.
- The project contains **20 dbt models and 20 registered sources**.
- Separate `dev` and `prod` targets are configured in the local dbt profile.
- The development target uses the `ecom_databricks` catalog; the deployment target uses the `ecom_deployement` catalog.

**Implementation note:** The PySpark notebooks remain the implementation of the Bronze, Silver, and Gold transformations. The current dbt SQL models primarily expose or materialize the existing source tables in the configured target environment; they do not independently reproduce the PySpark transformations.

## CI/CD and Deployment

The project uses version control and a separate dbt deployment target to keep development and deployment resources distinct.

| Environment | Catalog | Purpose |
|---|---|---|
| Development | `ecom_databricks` | Development tables and pipeline validation. |
| Deployment | `ecom_deployement` | Deployed source, Bronze, Silver, and Gold schemas and tables. |

The deployment catalog was created and populated, and the resulting tables were checked for expected data. Credentials and local `profiles.yml` configuration are excluded from source control.

## Data Lineage

The project uses Unity Catalog lineage to inspect table dependencies captured from Databricks operations. A consolidated project-level diagram was generated from the exported lineage records.

Add or keep the image at `docs/lineage/ecom_databricks_project_lineage.png` so GitHub can render it below:

![E-commerce project data lineage](docs/lineage/ecom_databricks_project_lineage.png)

The diagram represents captured table relationships. Databricks Catalog Explorer displays lineage from a selected table, while the consolidated diagram provides a wider project view.

## Repository Structure

```text
de_ecom_databricks/
├── ecom_databricks_project/
│   ├── notebooks/
│   │   └── ecom_lakehouse/
│   │       ├── 01_bronze/
│   │       ├── 02_silver/
│   │       └── 03_gold/
│   ├── models/
│   │   ├── bronze/
│   │   ├── silver/
│   │   ├── gold/
│   │   └── source/
│   ├── macros/
│   ├── analyses/
│   ├── seeds/
│   ├── snapshots/
│   ├── tests/
│   ├── dbt_project.yml
│   └── README.md
├── docs/
│   └── lineage/
│       └── ecom_databricks_project_lineage.png
├── .gitignore
└── README.md
```

## Setup and Execution

### Prerequisites

- Access to a Databricks workspace with Unity Catalog enabled.
- A catalog and schemas with the required permissions.
- Python and the Databricks notebook environment used by the project.
- Git for source control.
- dbt Core and the `dbt-databricks` adapter for the dbt component.

### 1. Clone the repository

```bash
git clone https://github.com/SahilDhotre16/de_ecom_databricks.git
cd de_ecom_databricks
```

### 2. Review the Databricks notebooks

Import or open the notebook source files under `ecom_databricks_project/notebooks/ecom_lakehouse/`. Update source-volume and metadata paths only when deploying to a different workspace or catalog. Keep Auto Loader schema and checkpoint paths persistent and separate for each ingestion stream.

### 3. Configure dbt locally

Install dbt Core with the Databricks adapter in your Python environment. Create a local `profiles.yml` for your workspace connection and configure the required `dev` and `prod` outputs. Do not commit the real profile, access token, or other credentials.

From the directory containing `dbt_project.yml`, validate the connection and project configuration:

```bash
dbt debug --target dev --profiles-dir <profiles-directory>
dbt parse --target dev --profiles-dir <profiles-directory>
dbt ls --target dev --profiles-dir <profiles-directory>
```

Use the appropriate profile directory for your local setup. Review the selected target and destination catalog before executing commands that materialize models.

## Data and Security Notes

- Source CSV datasets are stored in Databricks Volumes and are not committed to GitHub.
- Auto Loader checkpoint and schema-tracking directories are runtime metadata and are not committed to GitHub.
- `profiles.yml`, tokens, passwords, and `.env` files must remain local and excluded by `.gitignore`.
- Generated directories such as `target/`, `dbt_packages/`, and `logs/` are excluded from version control.
- The repository contains notebook source code, dbt project files, and documentation—not the underlying production data.

## Author

**Sahil Dhotre**  
Aspiring Data Engineer | PySpark | Databricks | SQL | dbt

LinkedIn: [Sahil Dhotre](https://www.linkedin.com/in/sahil-dhotre-77b00a34b/)

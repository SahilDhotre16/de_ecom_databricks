# E-commerce Data Engineering Pipeline — Databricks

An end-to-end e-commerce data engineering project that ingests and processes six CSV datasets using **Databricks, PySpark, Auto Loader, Delta Lake, Unity Catalog, and dbt Core**.

The project implements a Bronze–Silver–Gold medallion architecture, builds dimensional and fact tables, creates business-focused data marts, and demonstrates data lineage, version control, and CI/CD deployment.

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
        E["PySpark Cleaning<br/>and Standardization"]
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

    subgraph DELIVERY["VERSION CONTROL & DEPLOYMENT"]
        direction TB
        L["GitHub"]
        M["CI/CD"]
        N["dbt Core<br/>20 Models · 20 Sources"]
        O["Deployment Catalog"]

        L --> M --> N --> O
    end
```

## Tech Stack

| Category | Technologies |
|---|---|
| Data Platform | Databricks |
| Data Governance | Unity Catalog |
| Storage | Delta Lake, Databricks Volumes |
| Data Ingestion | Databricks Auto Loader |
| Processing | PySpark, SQL |
| Transformation Management | dbt Core, dbt-databricks |
| Architecture | Medallion Architecture |
| Data Modelling | Star Schema, Facts and Dimensions |
| Data Quality | Data validation and dbt sources |
| Deployment | Development and Production Targets |
| Version Control | Git, GitHub |
| CI/CD | GitHub-based deployment workflow |
| Development | Python, uv, VS Code |

## Dataset

The project uses six e-commerce CSV datasets containing approximately **926,820 records**.

| Source Dataset | Records |
|---|---:|
| Users | 100,000 |
| Products | 29,120 |
| Orders | 125,226 |
| Order Items | 181,759 |
| Inventory Items | 490,705 |
| Distribution Centers | 10 |
| **Total** | **926,820** |

The source CSV files are stored in Databricks Volumes and are not included in the GitHub repository.

## Medallion Architecture

### 1. Bronze Layer

The Bronze layer stores raw source data in Delta tables.

**Implementation:**
- CSV ingestion using Databricks Auto Loader.
- Schema inference and schema tracking.
- Persistent streaming checkpoints.
- Incremental file discovery and ingestion.
- Separate schema and checkpoint locations for each source.

**Tables:**
- `users_raw`
- `products_raw`
- `orders_raw`
- `order_items_raw`
- `inventory_items_raw`
- `distribution_centers_raw`

### 2. Silver Layer

The Silver layer applies data cleaning, standardization and validation using PySpark.

**Transformations:**
- Data type casting.
- Trimming and standardization of text columns.
- Email normalization.
- Gender standardization.
- Creation of customer full names.
- Handling missing brand values.
- Duplicate and null checks.
- Validation of primary identifiers.
- Timestamp and numeric data type conversions.

**Tables:**
- `silver_users`
- `silver_products`
- `silver_orders`
- `silver_order_items`
- `silver_inventory_items`
- `silver_distribution_centers`

### 3. Gold Layer

The Gold layer contains analytics-ready dimensional models, fact tables and business data marts.

**Dimension Tables**
- `dim_users`
- `dim_products`
- `dim_distribution_centers`

**Fact Tables**
- `fact_orders`
- `fact_order_items`
- `fact_inventory_items`

**Data Marts**

| Data Mart | Description |
|---|---|
| `sales_mart` | Order-item-level analytical dataset enriched with customer and product information. |
| `customer_mart` | Customer-level metrics containing aggregated order and item information. |

## Databricks Notebooks

The project contains five notebooks organized by processing layer.

| Notebook | Responsibility |
|---|---|
| Bronze Source Setup | Defines source locations and ingestion metadata. |
| Bronze Ingestion | Loads six CSV datasets into Bronze Delta tables using Auto Loader. |
| Silver Transformations | Cleans, standardizes and validates source data using PySpark. |
| Gold Dimensions and Facts | Creates dimension and fact tables. |
| Gold Data Marts | Builds sales and customer data marts. |

Notebook source files are maintained under:

`ecom_databricks_project/notebooks/ecom_lakehouse/`

## dbt Implementation

dbt Core is integrated with Databricks using the `dbt-databricks` adapter.

The project contains:

- 20 dbt SQL models.
- 20 registered Databricks sources.
- YAML source definitions.
- Separate development and production targets.
- SQL model references using dbt `source()`.

The current dbt models reference existing Databricks tables. The primary Bronze, Silver and Gold data transformations are implemented in the PySpark notebooks.

### dbt Commands

Validate the connection:

```bash
dbt debug --target dev --profiles-dir ..
```

Validate project configuration:

```bash
dbt parse --target dev --profiles-dir ..
```

List available models and sources:

```bash
dbt ls --target dev --profiles-dir ..
```

Generate documentation:

```bash
dbt docs generate --profiles-dir ..
```

## Development and Deployment

The project uses separate Databricks catalogs for development and deployment.

| Environment | Catalog | Purpose |
|---|---|---|
| Development | `ecom_databricks` | Development and validation of pipeline resources. |
| Production | `ecom_deployement` | Deployment environment containing source, Bronze, Silver and Gold schemas. |

The production deployment was completed and the expected data was verified in the deployment catalog.

## CI/CD and Version Control

Git and GitHub are used to maintain project source code and version history.

The CI/CD implementation supports deployment of the dbt project using the configured development and production targets.

The repository includes:
- Databricks notebook source files.
- dbt SQL models and YAML configurations.
- Project configuration.
- Documentation and lineage assets.
- Git-based version control.

Credentials, access tokens, local profiles, source datasets and generated runtime metadata are excluded from version control.

## Data Lineage

Databricks Unity Catalog lineage is used to inspect actual table dependencies across Bronze, Silver and Gold.

A consolidated project-level lineage diagram was generated using recorded Databricks lineage relationships.

![E-commerce Project Data Lineage](docs/lineage/ecom_databricks_project_lineage.png)

## Repository Structure

```text
de_ecom_databricks/
│
├── ecom_databricks_project/
│   ├── notebooks/
│   │   └── ecom_lakehouse/
│   │       ├── 01_bronze/
│   │       ├── 02_silver/
│   │       └── 03_gold/
│   │
│   ├── models/
│   │   ├── bronze/
│   │   ├── silver/
│   │   ├── gold/
│   │   │   └── marts/
│   │   └── source/
│   │
│   ├── macros/
│   ├── tests/
│   ├── snapshots/
│   ├── seeds/
│   ├── analyses/
│   ├── dbt_project.yml
│   ├── README.md
│   └── .gitignore
│
├── docs/
│   └── lineage/
│       └── ecom_databricks_project_lineage.png
│
├── .gitignore
└── README.md
```

## Setup

### Prerequisites

- Databricks workspace with Unity Catalog access.
- Python and uv.
- Git.
- dbt Core and the Databricks adapter.

### Clone the repository

```bash
git clone https://github.com/SahilDhotre16/de_ecom_databricks.git

cd de_ecom_databricks
```

### Configure dbt

Create a local `profiles.yml` containing your Databricks connection details.

Keep your access token and connection credentials out of GitHub.

Navigate to the dbt project directory:

```bash
cd ecom_databricks_project
```

Validate the connection:

```bash
dbt debug --profiles-dir ..
```

Review the models and sources:

```bash
dbt ls --profiles-dir ..
```

## Key Skills Demonstrated

- Building a layered data pipeline using the Medallion Architecture.
- Incremental file ingestion using Databricks Auto Loader.
- PySpark data cleaning and transformation.
- Working with Delta Lake and Unity Catalog.
- Designing dimensional and fact models.
- Creating business-focused analytical data marts.
- Managing dbt models and source definitions.
- Implementing development and production deployment targets.
- Tracking table-level data lineage.
- Version control and CI/CD using Git and GitHub.

## Author

**Sahil Dhotre**

Aspiring Data Engineer

Skills: Python | SQL | PySpark | Databricks | dbt | Data Engineering

LinkedIn: [Sahil Dhotre](https://www.linkedin.com/in/sahil-dhotre-77b00a34b/)

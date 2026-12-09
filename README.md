# E-commerce Analytics Pipeline — Databricks + PySpark + dbt
 
An end-to-end data engineering project that transforms raw e-commerce CSV files with ~0.93M records into analytics-ready datasets using **Databricks, PySpark, dbt Core, SQL, and a Medallion Architecture**.
 
The project demonstrates data ingestion into Unity Catalog, PySpark transformations, dimensional modeling, multi-environment deployment with dbt, and business-focused analytics models.
 
## Architecture
 
```mermaid
flowchart TB
    subgraph SRC["SOURCE"]
        CSV["<b>E-commerce CSV files</b><br/>users · orders · order_items<br/>products · inventory_items · distribution_centers"]
    end
 
    subgraph ING["INGESTION · Unity Catalog"]
        VOL["<b>Managed Volume</b><br/>ecom_databricks.bronze.sources"]
    end
 
    subgraph LAKE["DATABRICKS LAKEHOUSE · catalog ecom_databricks (dev) · PySpark notebooks"]
        direction LR
        BR["<b>BRONZE</b><br/>Raw tables<br/>6 source entities"]
        SI["<b>SILVER</b><br/>Cleaned and<br/>standardized tables"]
        GO["<b>GOLD</b><br/>Star schema<br/>dim_* · fact_* · marts"]
        BR ==> SI ==> GO
    end
 
    subgraph DEPLOY["DEPLOYMENT · dbt Core"]
        DBT["<b>dbt build --target prod</b><br/>sources · layered models<br/>custom generate_schema_name macro"]
    end
 
    subgraph PROD["PRODUCTION · catalog ecom_deployement"]
        direction LR
        PB["<b>bronze</b><br/>schema"]
        PS["<b>silver</b><br/>schema"]
        PG["<b>gold</b><br/>schema"]
    end
 
    subgraph SERVE["CONSUMPTION"]
        MART["<b>sales_mart · customer_mart</b><br/>Analytics-ready tables<br/>for BI and reporting"]
    end
 
    GH["<b>GitHub</b><br/>Version control<br/>No secrets in repo"]
 
    CSV -->|"upload"| VOL
    VOL -->|"load"| BR
    GO -->|"read as dbt sources"| DBT
    DBT -->|"build"| PB
    DBT -->|"build"| PS
    DBT -->|"build"| PG
    PG ==> MART
    GH -.->|"dbt project and notebooks"| DBT
 
    classDef source fill:#e8f0fe,stroke:#3b5bdb,stroke-width:2px,color:#111;
    classDef bronze fill:#f1d3a8,stroke:#8a5a1f,stroke-width:2px,color:#111;
    classDef silver fill:#e3e6ea,stroke:#6b7280,stroke-width:2px,color:#111;
    classDef gold fill:#fbe38a,stroke:#b7791f,stroke-width:2px,color:#111;
    classDef dbt fill:#ffe3dc,stroke:#e8590c,stroke-width:2px,color:#111;
    classDef serve fill:#d3f9d8,stroke:#2b8a3e,stroke-width:2px,color:#111;
    classDef git fill:#f1f3f5,stroke:#495057,stroke-width:2px,color:#111;
 
    class CSV,VOL source;
    class BR,PB bronze;
    class SI,PS silver;
    class GO,PG gold;
    class DBT dbt;
    class MART serve;
    class GH git;
 
    style LAKE fill:#f8f9fa,stroke:#868e96,stroke-dasharray: 6 4
    style PROD fill:#f8f9fa,stroke:#868e96,stroke-dasharray: 6 4
```
 
## Tech Stack
 
- **Platform:** Databricks (Unity Catalog, Serverless SQL Warehouse)
- **Transformation:** PySpark, Spark SQL
- **Deployment and Modeling:** dbt Core, dbt-databricks
- **Languages:** Python, SQL, Jinja
- **Data Format:** CSV
- **Architecture:** Medallion Architecture
- **Data Modeling:** Star Schema, Fact and Dimension Tables
- **Environments:** Separate development and production catalogs
- **Version Control:** Git and GitHub
 
## Dataset
 
The project uses synthetic e-commerce data based on a theLook-style dataset.
 
| Source table | Rows |
|---|---:|
| Users | 99,999 |
| Orders | 125,225 |
| Order Items | 181,758 |
| Products | 29,119 |
| Inventory Items | 490,704 |
| Distribution Centers | 9 |
 
**Total source records:** 926,814
 
## Medallion Architecture
 
### 1. Bronze Layer
 
- Loads the six source CSV files from a Unity Catalog volume into tables.
- Preserves source-level values without applying business cleaning.
 
### 2. Silver Layer
 
- Cleans and standardizes the source data using PySpark.
- Produces one cleaned table per source table.
 
### 3. Gold Layer
 
Builds analytics-ready dimensions, facts, and business marts.
 
**Dimension tables**
- `dim_users`
- `dim_products`
- `dim_distribution_centers`
 
**Fact tables**
- `fact_orders`
- `fact_order_items`
- `fact_inventory_items`
 
**Marts**
- `sales_mart`
- `customer_mart`
 
## Deployment with dbt
 
dbt reads the finished tables from the development catalog and publishes them to a production catalog, so the production environment is rebuilt with a single command.
 
| Target | Catalog | Schemas | Built by |
|---|---|---|---|
| `dev` | `ecom_databricks` | `bronze`, `silver`, `gold` | PySpark notebooks |
| `prod` | `ecom_deployement` | `bronze`, `silver`, `gold` | dbt |
 
A custom `generate_schema_name` macro creates clean `bronze`, `silver` and `gold` schemas in production instead of dbt's default `default_silver` style names. It only applies to the `prod` target, so development tables are never overwritten.
 
## Challenges and Solutions
 
1. **dbt could not find the `prod` target:** The profile file was not named `profiles.yml` and sat outside the project folder. It was renamed, moved to the dbt project root, and verified with `dbt debug --config-dir`.
2. **Models failed in `prod` with `TABLE_OR_VIEW_NOT_FOUND`:** The sources followed the active target, so in production they pointed at an empty catalog. The source definitions now point at the catalog that holds the upstream tables.
3. **All tables landed in the `default` schema:** Added per-layer `+schema` configuration and a custom `generate_schema_name` macro, limited to `prod`.
4. **Macro rejected with a YAML parsing error:** The macro had been saved with a `.yml` extension. It was moved to a `.sql` file in the `macros` folder.
5. **Credential exposure risk in a public repository:** The access token is read from an environment variable, and `profiles.yml` is excluded through `.gitignore`.
 
## Project Structure
 
```text
.
├── ecom_databricks_project/
│   ├── Data_lineage/
│   ├── analyses/
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── models/
│   │   ├── bronze/
│   │   ├── silver/
│   │   ├── gold/
│   │   │   └── marts/
│   │   └── source/
│   │       └── sources.yml
│   ├── notebooks/
│   │   └── ecom_lakehouse/
│   ├── seeds/
│   ├── snapshots/
│   ├── tests/
│   └── dbt_project.yml
├── .gitignore
└── README.md
```
 
*Note: `profiles.yml` is not in the repository. Keep actual credentials in your local `profiles.yml` and in environment variables, never in version control.*
 
## Setup and Execution
 
### Prerequisites
 
- A Databricks workspace with Unity Catalog and a SQL Warehouse
- Python 3.9 or later
- Git
- dbt Core and the dbt-databricks adapter
 
### 1. Clone the repository
 
```bash
git clone https://github.com/SahilDhotre16/de_ecom_databricks.git
cd de_ecom_databricks
```
 
### 2. Install dependencies
 
```bash
python -m venv .venv
pip install dbt-databricks
```
 
Activate the virtual environment on Windows:
 
```cmd
.venv\Scripts\activate
```
 
### 3. Configure Databricks credentials
 
Create `ecom_databricks_project/profiles.yml`:
 
```yaml
ecom_databricks_project:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: ecom_databricks
      schema: default
      host: <your-workspace-host>
      http_path: <your-sql-warehouse-http-path>
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 1
    prod:
      type: databricks
      catalog: ecom_deployement
      schema: default
      host: <your-workspace-host>
      http_path: <your-sql-warehouse-http-path>
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 1
```
 
Set your Databricks token as an environment variable:
 
```cmd
set DATABRICKS_TOKEN=your_token
```
 
Replace `your_token` with your actual token locally. Never commit real credentials.
 
### 4. Load the source CSV files
 
Upload the six CSV files to the Unity Catalog volume `/Volumes/ecom_databricks/bronze/sources`. Import the notebooks from `ecom_databricks_project/notebooks/ecom_lakehouse/` into your Databricks workspace and run them in order to build the Bronze, Silver and Gold tables in the `ecom_databricks` catalog.
 
### 5. Run dbt
 
From the directory containing `dbt_project.yml`, run:
 
```bash
dbt debug --target prod
dbt build --target prod
```
 
## Build Results
 
The validated production build reported:
 
| Metric | Result |
|---|---:|
| dbt models | 20 |
| Declared sources | 20 |
| Errors | 0 |
 
## Key Skills Demonstrated
 
- Building layered data transformation pipelines on Databricks
- Writing PySpark transformations in notebooks
- Designing fact and dimension tables
- Building analytical marts for business reporting
- Structuring a dbt project with sources, layered models and macros
- Creating reusable dbt macros
- Managing separate development and production environments
- Troubleshooting dbt configuration and schema-resolution issues
- Managing secrets and source control with Git
 
## Future Improvements
 
- Add dbt data tests (`unique`, `not_null`, `relationships`).
- Add dbt snapshots for slowly changing dimensions.
- Convert large fact tables to incremental models.
- Add automated CI checks for dbt compilation and testing.
- Schedule runs with Databricks Workflows.
- Add monitoring, failure alerts, and data freshness checks.
 
## Author
 
**Sahil Dhotre**
 
Aspiring Data Engineer | ETL Developer | SQL | Python | Databricks | PySpark | dbt
 
LinkedIn - https://www.linkedin.com/in/sahil-dhotre-77b00a34b/
 
GitHub - https://github.com/SahilDhotre16
 

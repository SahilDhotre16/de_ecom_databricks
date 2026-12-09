E-Commerce Data Engineering Project

Databricks | PySpark | dbt | Medallion Architecture

An end-to-end ETL project that ingests raw e-commerce CSV data into Databricks, transforms it with PySpark through a Medallion Architecture (Bronze, Silver, Gold), and deploys the modelled tables to a separate production catalog using dbt.

Contents
Project Overview
Architecture
Tech Stack
Key Features
Repository Structure
Data Model
Getting Started
Environments
Challenges and Solutions
Future Improvements
Author
Project Overview

Retail and e-commerce teams need clean, reliable data to answer questions about sales, customers, products and inventory. This project builds that pipeline from scratch:

Step	Stage	Description
1	Ingest	Load raw CSV files from a Unity Catalog volume into Bronze tables
2	Transform	Clean and standardise the data with PySpark into Silver tables
3	Model	Build a star schema (dimensions and facts) and business marts in the Gold layer
4	Deploy	Publish the modelled layers to a production catalog with dbt, using separate dev and prod targets
Architecture
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   1. SOURCE                                                  │
│      Raw CSV files (6) in a Unity Catalog volume             │
│                                                              │
└──────────────────────────────────────────────────────────────┘
                              │
                              │  Load as Bronze tables
                              ▼
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   2. DEVELOPMENT CATALOG  ·  ecom_databricks                 │
│      Built with PySpark notebooks on Databricks              │
│                                                              │
│      BRONZE ─────────► SILVER ─────────► GOLD                │
│      raw tables        cleaned tables    dimensions, facts,  │
│                                          marts               │
│                                                              │
└──────────────────────────────────────────────────────────────┘
                              │
                              │  dbt build --target prod
                              ▼
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   3. PRODUCTION CATALOG  ·  ecom_deployement                 │
│      Deployed and managed with dbt                           │
│                                                              │
│      bronze            silver            gold                │
│                                                              │
└──────────────────────────────────────────────────────────────┘
Layers
Layer	Purpose	Tables
Bronze	Raw data landed as tables, no business logic	users, products, orders, order_items, distribution_centers, inventory_items
Silver	Cleaned and standardised data	silver_users, silver_products, silver_orders, silver_order_items, silver_distribution_centers, silver_inventory_items
Gold	Analytics-ready star schema and marts	dim_users, dim_products, dim_distribution_centers, fact_orders, fact_order_items, fact_inventory_items, sales_mart, customer_mart
Tech Stack
Area	Tools
Platform	Databricks (Unity Catalog, Serverless SQL Warehouse)
Transformation	PySpark, Spark SQL
Modelling and deployment	dbt Core with the dbt-databricks adapter
Languages	Python, SQL, Jinja
Version control	Git, GitHub
Key Features
Medallion architecture with separate Bronze, Silver and Gold schemas.
Star schema with dimension and fact tables, plus sales_mart and customer_mart for reporting.
Multi-environment deployment: the dev target uses ecom_databricks and the prod target writes to ecom_deployement.
Custom generate_schema_name macro that creates clean bronze, silver and gold schemas in production, instead of dbt's default default_silver style names, while leaving the development catalog untouched.
Declared dbt sources, so every model traces back to its upstream table.
Secrets kept out of Git: credentials live in a git-ignored profiles.yml, and tokens are read from environment variables.
Repository Structure
.
├── ecom_databricks_project/          # dbt project
│   ├── models/
│   │   ├── bronze/                   # bronze_* models
│   │   ├── silver/                   # silver_* models
│   │   ├── gold/                     # dim_* and fact_* models
│   │   │   └── marts/                # sales_mart, customer_mart
│   │   └── source/
│   │       └── sources.yml           # source definitions
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── notebooks/
│   │   └── ecom_lakehouse/           # Databricks PySpark notebooks
│   ├── Data_lineage/                 # lineage documentation
│   ├── seeds/  snapshots/  tests/  analyses/
│   └── dbt_project.yml
├── .gitignore
└── README.md
Data Model
Type	Tables
Dimensions	dim_users, dim_products, dim_distribution_centers
Facts	fact_orders, fact_order_items, fact_inventory_items
Marts	sales_mart (sales performance), customer_mart (customer behaviour)
Getting Started
Prerequisites
Python 3.9 or later
A Databricks workspace with Unity Catalog and a SQL Warehouse
A Databricks personal access token
1. Clone and install
bash
git clone https://github.com/SahilDhotre16/de_ecom_databricks.git
cd de_ecom_databricks
python -m venv .venv
.venv\Scripts\activate          # macOS / Linux: source .venv/bin/activate
pip install dbt-databricks
2. Configure the dbt profile

Create ecom_databricks_project/profiles.yml. This file is git-ignored and must never be committed.

yaml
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

Set the token in your terminal:

bash
# Windows (cmd)
set DATABRICKS_TOKEN=<your-token>

# macOS / Linux
export DATABRICKS_TOKEN=<your-token>
3. Prepare the data
Upload the source CSVs (users, products, orders, order_items, distribution_centers, inventory_items) to the Unity Catalog volume /Volumes/ecom_databricks/bronze/sources.
Import the notebooks from ecom_databricks_project/notebooks/ecom_lakehouse/ into your Databricks workspace.
Run them in order to build the Bronze, Silver and Gold tables in the ecom_databricks catalog.
4. Run dbt
bash
cd ecom_databricks_project
dbt debug --target prod      # verify the connection
dbt build --target prod      # build all models in the production catalog
Environments
Target	Catalog	Schemas	Built by
dev	ecom_databricks	bronze, silver, gold	PySpark notebooks
prod	ecom_deployement	bronze, silver, gold	dbt
Challenges and Solutions
Challenge	Solution
dbt could not find the prod target	Placed profiles.yml in the project root with the exact filename dbt expects, and verified it with dbt debug --config-dir
Models failed in prod because sources poinE-Commerce Data Engineering Project

Databricks | PySpark | dbt | Medallion Architecture

An end-to-end ETL project that ingests raw e-commerce CSV data into Databricks, transforms it with PySpark through a Medallion Architecture (Bronze, Silver, Gold), and deploys the modelled tables to a separate production catalog using dbt.

Contents
Project Overview
Architecture
Tech Stack
Key Features
Repository Structure
Data Model
Getting Started
Environments
Challenges and Solutions
Future Improvements
Author
Project Overview

Retail and e-commerce teams need clean, reliable data to answer questions about sales, customers, products and inventory. This project builds that pipeline from scratch:

Step	Stage	Description
1	Ingest	Load raw CSV files from a Unity Catalog volume into Bronze tables
2	Transform	Clean and standardise the data with PySpark into Silver tables
3	Model	Build a star schema (dimensions and facts) and business marts in the Gold layer
4	Deploy	Publish the modelled layers to a production catalog with dbt, using separate dev and prod targets
Architecture
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   1. SOURCE                                                  │
│      Raw CSV files (6) in a Unity Catalog volume             │
│                                                              │
└──────────────────────────────────────────────────────────────┘
                              │
                              │  Load as Bronze tables
                              ▼
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   2. DEVELOPMENT CATALOG  ·  ecom_databricks                 │
│      Built with PySpark notebooks on Databricks              │
│                                                              │
│      BRONZE ─────────► SILVER ─────────► GOLD                │
│      raw tables        cleaned tables    dimensions, facts,  │
│                                          marts               │
│                                                              │
└──────────────────────────────────────────────────────────────┘
                              │
                              │  dbt build --target prod
                              ▼
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   3. PRODUCTION CATALOG  ·  ecom_deployement                 │
│      Deployed and managed with dbt                           │
│                                                              │
│      bronze            silver            gold                │
│                                                              │
└──────────────────────────────────────────────────────────────┘
Layers
Layer	Purpose	Tables
Bronze	Raw data landed as tables, no business logic	users, products, orders, order_items, distribution_centers, inventory_items
Silver	Cleaned and standardised data	silver_users, silver_products, silver_orders, silver_order_items, silver_distribution_centers, silver_inventory_items
Gold	Analytics-ready star schema and marts	dim_users, dim_products, dim_distribution_centers, fact_orders, fact_order_items, fact_inventory_items, sales_mart, customer_mart
Tech Stack
Area	Tools
Platform	Databricks (Unity Catalog, Serverless SQL Warehouse)
Transformation	PySpark, Spark SQL
Modelling and deployment	dbt Core with the dbt-databricks adapter
Languages	Python, SQL, Jinja
Version control	Git, GitHub
Key Features
Medallion architecture with separate Bronze, Silver and Gold schemas.
Star schema with dimension and fact tables, plus sales_mart and customer_mart for reporting.
Multi-environment deployment: the dev target uses ecom_databricks and the prod target writes to ecom_deployement.
Custom generate_schema_name macro that creates clean bronze, silver and gold schemas in production, instead of dbt's default default_silver style names, while leaving the development catalog untouched.
Declared dbt sources, so every model traces back to its upstream table.
Secrets kept out of Git: credentials live in a git-ignored profiles.yml, and tokens are read from environment variables.
Repository Structure
.
├── ecom_databricks_project/          # dbt project
│   ├── models/
│   │   ├── bronze/                   # bronze_* models
│   │   ├── silver/                   # silver_* models
│   │   ├── gold/                     # dim_* and fact_* models
│   │   │   └── marts/                # sales_mart, customer_mart
│   │   └── source/
│   │       └── sources.yml           # source definitions
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── notebooks/
│   │   └── ecom_lakehouse/           # Databricks PySpark notebooks
│   ├── Data_lineage/                 # lineage documentation
│   ├── seeds/  snapshots/  tests/  analyses/
│   └── dbt_project.yml
├── .gitignore
└── README.md

Data Model
Type	Tables
Dimensions	dim_users, dim_products, dim_distribution_centers
Facts	fact_orders, fact_order_items, fact_inventory_items
Marts	sales_mart (sales performance), customer_mart (customer behaviour)
Getting Started
Prerequisites
Python 3.9 or later
A Databricks workspace with Unity Catalog and a SQL Warehouse
A Databricks personal access token
1. Clone and install
bash
git clone https://github.com/SahilDhotre16/de_ecom_databricks.git
cd de_ecom_databricks
python -m venv .venv
.venv\Scripts\activate          # macOS / Linux: source .venv/bin/activate
pip install dbt-databricks

3. Configure the dbt profile

Create ecom_databricks_project/profiles.yml. This file is git-ignored and must never be committed.

yaml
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

Set the token in your terminal:

bash
# Windows (cmd)
set DATABRICKS_TOKEN=<your-token>

# macOS / Linux
export DATABRICKS_TOKEN=<your-token>
3. Prepare the data
Upload the source CSVs (users, products, orders, order_items, distribution_centers, inventory_items) to the Unity Catalog volume /Volumes/ecom_databricks/bronze/sources.
Import the notebooks from ecom_databricks_project/notebooks/ecom_lakehouse/ into your Databricks workspace.
Run them in order to build the Bronze, Silver and Gold tables in the ecom_databricks catalog.
4. Run dbt
bash
cd ecom_databricks_project
dbt debug --target prod      # verify the connection
dbt build --target prod      # build all models in the production catalog
Environments
Target	Catalog	Schemas	Built by
dev	ecom_databricks	bronze, silver, gold	PySpark notebooks
prod	ecom_deployement	bronze, silver, gold	dbt
Challenges and Solutions
Challenge	Solution
dbt could not find the prod target	Placed profiles.yml in the project root with the exact filename dbt expects, and verified it with dbt debug --config-dir
Models failed in prod because sources pointed to the empty production catalog	Pointed the source definitions at the catalog that holds the upstream tables instead of following the active target
All tables landed in the default schema	Added +schema configs per layer and a custom generate_schema_name macro, limited to prod so development data is never overwritten
Risk of leaking credentials in a public repository	Moved the token to an environment variable and added profiles.yml to .gitignore
Future Improvements
Add dbt tests (unique, not_null, relationships, accepted_values)
Generate dbt documentation with column-level descriptions
Convert large fact tables to incremental models
Automate deployment with a CI/CD pipeline (GitHub Actions)
Schedule runs with Databricks Workflows
Add a BI dashboard on top of the Gold marts
Author

Sahil Dhotre Aspiring Data Engineer | ETL Developer

GitHub: SahilDhotre16
LinkedIn: <add your LinkedIn URL>
Email: <add your email>

Open to junior data engineer, ETL developer and trainee data engineer opportunities.ted to the empty production catalog	Pointed the source definitions at the catalog that holds the upstream tables instead of following the active target
All tables landed in the default schema	Added +schema configs per layer and a custom generate_schema_name macro, limited to prod so development data is never overwritten
Risk of leaking credentials in a public repository	Moved the token to an environment variable and added profiles.yml to .gitignore
Future ImprovementsE-Commerce Data Engineering Project

Databricks | PySpark | dbt | Medallion Architecture

An end-to-end ETL project that ingests raw e-commerce CSV data into Databricks, transforms it with PySpark through a Medallion Architecture (Bronze, Silver, Gold), and deploys the modelled tables to a separate production catalog using dbt.

Contents
Project Overview
Architecture
Tech Stack
Key Features
Repository Structure
Data Model
Getting Started
Environments
Challenges and Solutions
Future Improvements
Author
Project Overview

Retail and e-commerce teams need clean, reliable data to answer questions about sales, customers, products and inventory. This project builds that pipeline from scratch:

Step	Stage	Description
1	Ingest	Load raw CSV files from a Unity Catalog volume into Bronze tables
2	Transform	Clean and standardise the data with PySpark into Silver tables
3	Model	Build a star schema (dimensions and facts) and business marts in the Gold layer
4	Deploy	Publish the modelled layers to a production catalog with dbt, using separate dev and prod targets
Architecture
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   1. SOURCE                                                  │
│      Raw CSV files (6) in a Unity Catalog volume             │
│                                                              │
└──────────────────────────────────────────────────────────────┘
                              │
                              │  Load as Bronze tables
                              ▼
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   2. DEVELOPMENT CATALOG  ·  ecom_databricks                 │
│      Built with PySpark notebooks on Databricks              │
│                                                              │
│      BRONZE ─────────► SILVER ─────────► GOLD                │
│      raw tables        cleaned tables    dimensions, facts,  │
│                                          marts               │
│                                                              │
└──────────────────────────────────────────────────────────────┘
                              │
                              │  dbt build --target prod
                              ▼
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│   3. PRODUCTION CATALOG  ·  ecom_deployement                 │
│      Deployed and managed with dbt                           │
│                                                              │
│      bronze            silver            gold                │
│                                                              │
└──────────────────────────────────────────────────────────────┘
Layers
Layer	Purpose	Tables
Bronze	Raw data landed as tables, no business logic	users, products, orders, order_items, distribution_centers, inventory_items
Silver	Cleaned and standardised data	silver_users, silver_products, silver_orders, silver_order_items, silver_distribution_centers, silver_inventory_items
Gold	Analytics-ready star schema and marts	dim_users, dim_products, dim_distribution_centers, fact_orders, fact_order_items, fact_inventory_items, sales_mart, customer_mart
Tech Stack
Area	Tools
Platform	Databricks (Unity Catalog, Serverless SQL Warehouse)
Transformation	PySpark, Spark SQL
Modelling and deployment	dbt Core with the dbt-databricks adapter
Languages	Python, SQL, Jinja
Version control	Git, GitHub
Key Features
Medallion architecture with separate Bronze, Silver and Gold schemas.
Star schema with dimension and fact tables, plus sales_mart and customer_mart for reporting.
Multi-environment deployment: the dev target uses ecom_databricks and the prod target writes to ecom_deployement.
Custom generate_schema_name macro that creates clean bronze, silver and gold schemas in production, instead of dbt's default default_silver style names, while leaving the development catalog untouched.
Declared dbt sources, so every model traces back to its upstream table.
Secrets kept out of Git: credentials live in a git-ignored profiles.yml, and tokens are read from environment variables.
Repository Structure
.
├── ecom_databricks_project/          # dbt project
│   ├── models/
│   │   ├── bronze/                   # bronze_* models
│   │   ├── silver/                   # silver_* models
│   │   ├── gold/                     # dim_* and fact_* models
│   │   │   └── marts/                # sales_mart, customer_mart
│   │   └── source/
│   │       └── sources.yml           # source definitions
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── notebooks/
│   │   └── ecom_lakehouse/           # Databricks PySpark notebooks
│   ├── Data_lineage/                 # lineage documentation
│   ├── seeds/  snapshots/  tests/  analyses/
│   └── dbt_project.yml
├── .gitignore
└── README.md
Data Model
Type	Tables
Dimensions	dim_users, dim_products, dim_distribution_centers
Facts	fact_orders, fact_order_items, fact_inventory_items
Marts	sales_mart (sales performance), customer_mart (customer behaviour)
Getting Started
Prerequisites
Python 3.9 or later
A Databricks workspace with Unity Catalog and a SQL Warehouse
A Databricks personal access token
1. Clone and install
bash
git clone https://github.com/SahilDhotre16/de_ecom_databricks.git
cd de_ecom_databricks
python -m venv .venv
.venv\Scripts\activate          # macOS / Linux: source .venv/bin/activate
pip install dbt-databricks
2. Configure the dbt profile

Create ecom_databricks_project/profiles.yml. This file is git-ignored and must never be committed.

yaml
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

Set the token in your terminal:

bash
# Windows (cmd)
set DATABRICKS_TOKEN=<your-token>

# macOS / Linux
export DATABRICKS_TOKEN=<your-token>
3. Prepare the data
Upload the source CSVs (users, products, orders, order_items, distribution_centers, inventory_items) to the Unity Catalog volume /Volumes/ecom_databricks/bronze/sources.
Import the notebooks from ecom_databricks_project/notebooks/ecom_lakehouse/ into your Databricks workspace.
Run them in order to build the Bronze, Silver and Gold tables in the ecom_databricks catalog.
4. Run dbt
bash
cd ecom_databricks_project
dbt debug --target prod      # verify the connection
dbt build --target prod      # build all models in the production catalog
Environments
Target	Catalog	Schemas	Built by
dev	ecom_databricks	bronze, silver, gold	PySpark notebooks
prod	ecom_deployement	bronze, silver, gold	dbt
Challenges and Solutions
Challenge	Solution
dbt could not find the prod target	Placed profiles.yml in the project root with the exact filename dbt expects, and verified it with dbt debug --config-dir
Models failed in prod because sources pointed to the empty production catalog	Pointed the source definitions at the catalog that holds the upstream tables instead of following the active target
All tables landed in the default schema	Added +schema configs per layer and a custom generate_schema_name macro, limited to prod so development data is never overwritten
Risk of leaking credentials in a public repository	Moved the token to an environment variable and added profiles.yml to .gitignore
Future Improvements
Add dbt tests (unique, not_null, relationships, accepted_values)
Generate dbt documentation with column-level descriptions
Convert large fact tables to incremental models
Automate deployment with a CI/CD pipeline (GitHub Actions)
Schedule runs with Databricks Workflows
Add a BI dashboard on top of the Gold marts
Author

Sahil Dhotre Aspiring Data Engineer | ETL Developer

GitHub: SahilDhotre16
LinkedIn: <add your LinkedIn URL>
Email: <add your email>

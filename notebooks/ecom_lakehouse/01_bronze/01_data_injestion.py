# Databricks notebook source
# MAGIC %md
# MAGIC # Data Injestion

# COMMAND ----------

catalog_name = "ecom_databricks"
source_path = "/Volumes/ecom_databricks/bronze/sources/"
metadata_path = "/Volumes/ecom_databricks/bronze/pipeline_metadata/"
schema_path = metadata_path + "schemas/ecom/"
checkpoint_path = metadata_path + "checkpoint/ecom/"
print("Project configuration completed!")

# COMMAND ----------

files = dbutils.fs.ls(source_path)

for file in files:
    print(file.name, file.size)

# COMMAND ----------

source_path = "/Volumes/ecom_databricks/bronze/sources/"

table_files = [
    "users.csv",
    "products.csv",
    "orders.csv",
    "order_items.csv",
    "inventory_items.csv",
    "distribution_centers.csv"
]

for file_name in table_files:
    print(f"\n{'=' * 70}")
    print(f"FILE: {file_name}")
    print(f"{'=' * 70}")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(source_path + file_name)
    )

    df.printSchema()
    df.show(5, truncate=False)

# COMMAND ----------

users_schema_path = schema_path + "users/"
users_checkpoint_path = checkpoint_path + "users/"
users_table = f"{catalog_name}.bronze.users_raw"

# COMMAND ----------

ecom_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", users_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("pathGlobFilter", "users.csv")
    .load(source_path)
)

query = (
    ecom_stream.writeStream
    .format("delta")
    .option("checkpointLocation", users_checkpoint_path)
    .trigger(availableNow=True)
    .toTable("users_raw")
)

query.awaitTermination()

print("ecom Bronze ingestion completed!")

# COMMAND ----------

ecom_orders = (
    spark.readStream
    .format("cloudfiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", schema_path + "orders/")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("pathGlobFilter", "orders.csv")
    .load(source_path)
)
query2 = (
    ecom_orders.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path + "orders/")
    .trigger(availableNow=True)
    .toTable("orders_raw")
)

query2.awaitTermination()

print("ecom Bronze ingestion completed!")


# COMMAND ----------

spark.table("orders_raw").count()

# COMMAND ----------

ecom_products = (
    spark.readStream
    .format("cloudfiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", schema_path + "products/")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("pathGlobFilter", "products.csv")
    .load(source_path)
)
query3 = (
    ecom_products.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path + "products/")
    .trigger(availableNow=True)
    .toTable("products_raw")
)

query3.awaitTermination()

print("ecom Bronze ingestion completed!")


# COMMAND ----------

spark.table("products_raw").count()

# COMMAND ----------

ecom_order_items = (
    spark.readStream
    .format("cloudfiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", schema_path + "order_items/")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("pathGlobFilter", "order_items.csv")
    .load(source_path)
)
query4 = (
    ecom_order_items.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path + "order_items/")
    .trigger(availableNow=True)
    .toTable("order_items_raw")
)

query4.awaitTermination()

print("ecom Bronze ingestion completed!")


# COMMAND ----------

spark.table("order_items_raw").count()

# COMMAND ----------

ecom_distribution_centers = (
    spark.readStream
    .format("cloudfiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemalocation", schema_path + "distribution_centers/")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("pathGlobFilter", "distribution_centers.csv")
    .load(source_path)
)

query5 = (
    ecom_distribution_centers.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path + "distribution_centers/")
    .trigger(availableNow=True)
    .toTable("distribution_centers_raw")
)

query5.awaitTermination()

print("ecom Bronze ingestion completed!")

spark.table("distribution_centers_raw").count()

# COMMAND ----------

ecom_inventory_items = (
    spark.readStream
    .format("cloudfiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", schema_path + "inventory_items/")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("pathGlobFilter", "inventory_items.csv")
    .load(source_path)
)

query6 = (
    ecom_inventory_items.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path + "inventory_items/")
    .trigger(availableNow=True)
    .toTable("inventory_items_raw")
)

query6.awaitTermination()

print("ecom Bronze ingestion completed!")

spark.table("inventory_items_raw").count()

# COMMAND ----------

tables = [
    "users_raw",
    "products_raw",
    "orders_raw",
    "order_items_raw",
    "inventory_items_raw",
    "distribution_centers_raw"
]

for table in tables:
    df = spark.table(f"ecom_databricks.bronze.{table}")
    print(f"{table}: {df.count():,} rows | {len(df.columns)} columns")

# COMMAND ----------


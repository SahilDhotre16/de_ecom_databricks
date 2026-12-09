# Databricks notebook source
catalog_name = "ecom_databricks"
silver_schema  = f"{catalog_name}.silver"
gold_schema = f"{catalog_name}.gold"

print("gold layer config completed")

# COMMAND ----------

silver_tables = ["silver_users",
                 "silver_orders",
                 "silver_products",
                 "silver_order_items",
                 "silver_inventory_items",
                 "silver_distribution_centers"]

for table in silver_tables:
    df = spark.table(f"{silver_schema}.{table}")
    print(f"{table}:{df.count():,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ### creating dim_users

# COMMAND ----------

gold_users_df = spark.table(f"{silver_schema}.silver_users")
display(gold_users_df.printSchema())

# COMMAND ----------

from pyspark.sql import functions as F

gold_users = gold_users_df.select(
    F.col("id").alias("user_id"),
    F.concat_ws(
        " ",
        F.col("first_name"),
        F.col("last_name")
    ).alias("full_name"),
    F.col("email"),
    F.col("age"),
    F.col("gender"),
    F.col("state"),
    F.col("street_address"),
    F.col("postal_code"),
    F.col("city"),
    F.col("country"),
    F.col("traffic_source"),
    F.col("created_at")
)

display(gold_users.count())

# COMMAND ----------

gold_table = f"{gold_schema}.dim_users"

gold_users.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(gold_table)

print("dim users created")

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ecom_databricks.gold.dim_users
# MAGIC ALTER COLUMN user_id SET NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ### creating dim_products|[](url)

# COMMAND ----------

gold_products_df = spark.table(f"{silver_schema}.silver_products")
display(gold_products_df.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F

gold_products = gold_products_df.select(
    F.col("id").alias("product_id"),
    F.col("name").alias("product_name"),
    F.col("brand"),
    F.col("cost"),
    F.col("category"),
    F.col("retail_price"),
    F.col("department"),
    F.col("sku"),
    F.col("distribution_center_id")
)
display(gold_products.limit(10))


# COMMAND ----------

gold_table = f"{gold_schema}.dim_products"

gold_products.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(gold_table)

print("dim products created")

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ecom_databricks.gold.dim_products
# MAGIC ALTER COLUMN product_id SET NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ### creating dim_distribution_centers 

# COMMAND ----------

gold_distribution_centers_df = spark.table(f"{silver_schema}.silver_distribution_centers")
display(gold_distribution_centers_df)

# COMMAND ----------

from pyspark.sql import functions as F

gold_distribution_centers = gold_distribution_centers_df.select(
    F.col("id").alias("distribution_center_id"),
    F.col("name").alias("center_name"),
    F.col("latitude"),
    F.col("longitude")
)
display(gold_distribution_centers)

# COMMAND ----------

gold_table = f"{gold_schema}.dim_distribution_centers"

gold_distribution_centers.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(gold_table)

print("dim distribution centers created")

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ecom_databricks.gold.dim_distribution_centers
# MAGIC ALTER COLUMN distribution_center_id SET NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ### creating fact_orders

# COMMAND ----------

gold_orders_df = spark.table(f"{silver_schema}.silver_orders")
print("total record:",gold_orders_df.count())
display(gold_orders_df.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F 

gold_orders = gold_orders_df.select(
    F.col("order_id"),
    F.col("user_id"),
    F.col("status"),
    F.col("created_at"),
    F.col("num_of_item"),
    F.col("returned_at"),
    F.col("shipped_at"),
    F.col("delivered_at")
)
display(gold_orders.limit(10))

# COMMAND ----------

gold_table = f"{gold_schema}.fact_orders"

gold_orders.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(gold_table)

print("fact orders is  created")

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ecom_databricks.gold.fact_orders
# MAGIC ALTER COLUMN order_id SET NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ### creating fact_order_items

# COMMAND ----------

gold_order_items_df = spark.table(f"{silver_schema}.silver_order_items")
print("total record:",gold_order_items_df.count())
display(gold_order_items_df.limit(10))

# COMMAND ----------

gold_order_items = gold_order_items_df.select("*")
display(gold_order_items.limit(10))

# COMMAND ----------

gold_table = f"{gold_schema}.fact_order_items"

gold_order_items.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(gold_table)

print("fact order items is  created")
print("total record:", spark.table(gold_table).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ecom_databricks.gold.fact_order_items
# MAGIC ALTER COLUMN id SET NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ### creating fact_inventory_items

# COMMAND ----------

gold_inventory_items_df = spark.table(f"{silver_schema}.silver_inventory_items")
print("total record:",gold_inventory_items_df.count())
display(gold_inventory_items_df.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F

gold_inventory_items = gold_inventory_items_df.select(
    F.col("id").alias("inventory_item_id"),
    F.col("product_id"),
    F.col("created_at"),
     F.col("sold_at").isNotNull().alias("is_sold"),
    F.col("sold_at"),
    F.col("cost"),
    F.col("product_distribution_center_id").alias("distribution_center_id")
)
display(gold_inventory_items.limit(10))

# COMMAND ----------

gold_table = f"{gold_schema}.fact_inventory_items"

gold_inventory_items.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(gold_table)

print("fact inventory items is  created")
print("total record:", spark.table(gold_table).count())

# COMMAND ----------


# Databricks notebook source
catalog_name = "ecom_databricks"
bronze_schema = f"{catalog_name}.bronze"
silver_schema = f"{catalog_name}.silver"

print("silver layer config completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transforming bronze users

# COMMAND ----------

users_bronze_df = spark.table(f"{bronze_schema}.users_raw")
print("total record",users_bronze_df.count())
users_bronze_df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F


duplicate_ids = (
    users_bronze_df
    .groupBy("id")
    .count()
    .filter(F.col("count") > 1)
)
display(duplicate_ids)


users = users_bronze_df.select(F.col("id").cast("long").alias("id"),
                               F.trim("first_name").alias("first_name"),
                               F.trim("last_name").alias("last_name"),
                               F.lower(F.trim("email")).alias("email"),
                               F.col("age").cast("int").alias("age"),
                               F.when(F.upper(F.trim("gender")) == "M", "Male")
                               .when(F.upper(F.trim("gender")) == "F", "Female")
                               .otherwise("Unknown").alias("gender"),
                               F.trim("state").alias("state"),
                               F.trim("street_address").alias("street_address"),
                               F.trim("postal_code").alias("postal_code"),
                               F.trim("city").alias("city"),
                               F.trim("country").alias("country"),
                               F.col("latitude").cast("double").alias("latitude"),
                               F.col("longitude").cast("double").alias("longitude"),
                               F.trim("traffic_source").alias("traffic_source"),
                               F.to_timestamp("created_at").alias("created_at")
)
display(users)
                               
            


# COMMAND ----------

from pyspark.sql import functions as F

string_columns = [
    c for c, dtype in users.dtypes if dtype == "string"
]
null_counts = users.select([
        F.count(F.when(F.col(c).isNull(), 1)).alias(c)
        for c in users.columns
    ])
display(null_counts)

# COMMAND ----------

duplicate_ids = (
    users.groupBy("id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)
print(duplicate_ids)

print("Total records:", users.count())
print("Duplicate IDs:", duplicate_ids)

# Check standardized gender values
users.groupBy("gender").count().show()


# COMMAND ----------

silver_table = f"{silver_schema}.silver_users"

users.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(silver_table)
                 
print("users silver table created")
                
             

# COMMAND ----------

# MAGIC %md
# MAGIC ### writing users into silver schema

# COMMAND ----------

print("total records:",spark.table(silver_table).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC alter table ecom_databricks.silver.silver_users
# MAGIC alter column id set not null;

# COMMAND ----------

# MAGIC %md
# MAGIC ### transforming products

# COMMAND ----------

products_bronze_df = spark.table(f"{bronze_schema}.products_raw")
print("total records:", products_bronze_df.count())
products_bronze_df.printSchema()


# COMMAND ----------

from pyspark.sql import functions as F

duplicate_ids = (
    products_bronze_df
    .groupBy("id")
    .count()
    .filter(F.col("count") > 1)
)
display(duplicate_ids)


products = products_bronze_df.select(
                                F.col("id").cast("Bigint").alias("id"),
                                F.trim("name").alias("name"),
                                F.when(
                                    F.col("brand").isNull() | 
                                    (F.trim(F.col("brand")) == ""),
                                     "Unknown"
                                     ).otherwise(F.trim("brand")).alias("brand"),                         
                                F.col("cost").cast("decimal(18,4)").alias("cost"),
                                F.trim("category").alias("category"),
                                F.col("retail_price").cast("decimal(18,2)").alias("retail_price"),
                                F.trim("department").alias("department"),
                                F.trim("sku").alias("sku"),
                                F.trim("distribution_center_id").cast("int").alias("distribution_center_id")
)
display(products)

# COMMAND ----------

from pyspark.sql import functions as F

null_counts = products.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in products.columns
])

display(null_counts)

# COMMAND ----------

invalid_products = products.filter(
F.col("name").isNull() | (F.trim(F.col("name")) == ""))

display(invalid_products)

# COMMAND ----------

# MAGIC %sql
# MAGIC alter table ecom_databricks.silver.silver_products
# MAGIC alter column id set not null

# COMMAND ----------

# MAGIC %md
# MAGIC ### writing products into silver

# COMMAND ----------

silver_table = f"{silver_schema}.silver_products"

products.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(silver_table)
                 
print("products silver table created")
print("total records:",spark.table(silver_table).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transforming orders 

# COMMAND ----------

bronze_order_df = spark.table(f"{bronze_schema}.orders_raw")
print("total records:", bronze_order_df.count())
bronze_order_df.printSchema()

# COMMAND ----------

display(bronze_order_df)

# COMMAND ----------

display(bronze_order_df)

# COMMAND ----------

from pyspark.sql import functions as F

duplicate_ids = (
    bronze_order_df
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
)
display(duplicate_ids)



orders = bronze_order_df.select(
                                F.col("order_id").cast("int").alias("order_id"),
                                F.col("user_id").cast("int").alias("user_id"),
                                F.trim("status").alias("status"),
                                F.when(F.upper(F.trim("gender")) == "M", "Male")
                                    .when(F.upper(F.trim("gender")) == "F", "Female")
                                    .otherwise("Unknown").alias("gender"),
                                F.col("created_at").cast("timestamp").alias("created_at"),
                                F.col("num_of_item").cast("int").alias("num_of_item"),
                                F.col("returned_at").cast("timestamp").alias("returned_at"),
                                F.col("shipped_at").cast("timestamp").alias("shipped_at"),
                                F.col("delivered_at").cast("timestamp").alias("delivered_at")
)
display(orders)

# COMMAND ----------

from pyspark.sql import functions as F

null_counts = orders.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in orders.columns
])

display(null_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### writing orders into silver

# COMMAND ----------

silver_table = f"{silver_schema}.silver_orders"

orders.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(silver_table)
                 
print("orders silver table created")
print("total records:",spark.table(silver_table).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC alter table ecom_databricks.silver.silver_orders
# MAGIC alter column order_id set not null;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transforming Order items

# COMMAND ----------

order_items_bronze_df = spark.table(f"{bronze_schema}.order_items_raw")
print("total records:", order_items_bronze_df.count())
display(order_items_bronze_df.printSchema())


# COMMAND ----------

display(order_items_bronze_df)

# COMMAND ----------

from pyspark.sql import functions as F

duplicate_ids = (
    order_items_bronze_df
    .groupBy("id")
    .count()
    .filter(F.col("count") > 1)
)
display(duplicate_ids)

order_items = order_items_bronze_df.select(
    F.col("id").cast("int").alias("id"),
    F.col("order_id").cast("int").alias("order_id"),
    F.col("user_id").cast("Bigint").alias("user_id"),
    F.col("product_id").cast("Bigint").alias("product_id"),
    F.col("inventory_item_id").cast("int").alias("inventory_item_id"),
    F.trim("status").alias("status"),
    F.col("created_at").cast("timestamp").alias("created_at"),
    F.col("shipped_at").cast("timestamp").alias("shipped_at"),
    F.col("delivered_at").cast("timestamp").alias("delivered_at"),
    F.col("returned_at").cast("timestamp").alias("returned_at"),
    F.col("sale_price").cast("decimal(10,3)").alias("sale_price")
    
)

display(order_items)


# COMMAND ----------

from pyspark.sql import functions as F

null_counts = order_items.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in order_items.columns
])

display(null_counts)

# COMMAND ----------

silver_table = f"{silver_schema}.silver_order_items"

order_items.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(silver_table)
                 
print("order_items silver table created")
print("total records:",spark.table(silver_table).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC alter table ecom_databricks.silver.silver_order_items
# MAGIC alter column order_id set not null

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transforming inventory items

# COMMAND ----------

inventory_items_bronze_df = spark.table(f"{bronze_schema}.inventory_items_raw")
print("total records:", inventory_items_bronze_df.count())
display(inventory_items_bronze_df.printSchema())

# COMMAND ----------

display(inventory_items_bronze_df)

# COMMAND ----------

from pyspark.sql import functions as F

duplicate_ids = (
    inventory_items_bronze_df
    .groupBy("id")
    .count()
    .filter(F.col("count") > 1)
)
display(duplicate_ids)


inventory_items = inventory_items_bronze_df.select(
    F.col("id").cast("Bigint").alias("id"),
    F.col("product_id").cast("Bigint").alias("product_id"),
    F.to_timestamp("created_at").alias("created_at"),
    F.to_timestamp("sold_at").alias("sold_at"),
    F.col("cost").cast("decimal(18,4)").alias("cost"),
    F.when( 
        F.col("product_brand").isNull() |
        (F.trim(F.col("product_brand")) == ""),"Unknown")
        .otherwise(F.trim("product_brand"))
        .alias("product_brand"),
    F.col("product_retail_price").cast("decimal(18,2)").alias("product_retail_price"),
    F.trim("product_department").alias("product_department"),
    F.trim("product_sku").alias("product_sku"),
    F.col("product_distribution_center_id").cast("int")\
        .alias("product_distribution_center_id")
)

display(inventory_items)

# COMMAND ----------

from pyspark.sql import functions as F

null_counts = inventory_items.select([
    F.count(F.when(F.col(c).isNull(),1)).alias(c)
    for c in inventory_items.columns
])

display(null_counts)

# COMMAND ----------

from pyspark.sql import functions as F

null_counts = inventory_items.select([
    F.count(F.when(F.col(c).isNull(),1)).alias(c)
    for c in inventory_items.columns
])

display(null_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing inventory items in silver

# COMMAND ----------

silver_table = f"{silver_schema}.silver_inventory_items"

inventory_items.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(silver_table)
                 
print("inventory_items silver table created")
print("total records:",spark.table(silver_table).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transforming distribution centers

# COMMAND ----------

distribution_center_bronze_df = spark.table(f"{bronze_schema}.distribution_centers_raw")
print("total records:", distribution_center_bronze_df.count())
display(distribution_center_bronze_df.printSchema())
display(distribution_center_bronze_df)

# COMMAND ----------

from pyspark.sql import functions as F

duplicate_ids = ( distribution_center_bronze_df
    .groupBy("id")
    .count()
    .filter(F.col("count") > 1)
)
display(duplicate_ids)

distribution_centers = distribution_center_bronze_df.select(
    F.col("id").cast("int").alias("id"),
    F.trim("name").alias("name"),
    F.col("latitude").cast("double").alias("latitude"),
    F.col("longitude").cast("double").alias("longitude")
)

display(distribution_centers)

# COMMAND ----------

from pyspark.sql import functions as F

null_counts = distribution_centers.select([
    F.count(F.when(F.col(c).isNull(),1)).alias(c)
    for c in distribution_centers.columns
])

display(null_counts)

# COMMAND ----------

silver_table = f"{silver_schema}.silver_distribution_centers"

distribution_centers.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(silver_table)
                 
print("distribution_centers silver table created")
print("total records:",spark.table(silver_table).count())

# COMMAND ----------


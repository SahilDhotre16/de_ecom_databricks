# Databricks notebook source
catalog_name = "ecom_databricks"
gold_schema = f"{catalog_name}.gold"

print("gold data marts config completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sales Mart

# COMMAND ----------

spark.sql("show tables in ecom_databricks.gold").show(truncate=False)

# COMMAND ----------

for table in [
    "fact_order_items",
    "dim_products",
    "dim_users"
]:
    print(f"{table}")
    spark.table(f"{gold_schema}.{table}").printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

fact_order_items_df = spark.table(
    "ecom_databricks.gold.fact_order_items"
)
dim_products_df = spark.table(
    "ecom_databricks.gold.dim_products"
)
dim_users_df = spark.table(
    "ecom_databricks.gold.dim_users"
)

# COMMAND ----------

from pyspark.sql import functions as F

sales_mart = (
    fact_order_items_df.alias("fot")
    
    .join(
    dim_products_df.alias("dp"),
    F.col("fot.product_id") == F.col("dp.product_id"),"left")

    .join(
        dim_users_df.alias("du"),
        F.col("fot.user_id") == F.col("du.user_id"),"left")
    
    .select(
        #from dim_users
        F.col("du.user_id").alias("customer_id"),
        F.col("du.full_name"),
        F.col("du.email"),
        F.col("du.age"),
        F.col("du.gender"),
        F.col("du.country"),
        F.col("du.city"),
        F.col("du.traffic_source"),

        #from dim_products
        F.col("dp.product_id"),
        F.col("dp.product_name"),
        F.col("dp.brand").alias("product_brand"),
        F.col("dp.cost"),
        F.col("dp.category"),
        F.col("dp.retail_price"),
        F.col("dp.department"),
        F.col("dp.sku"),

        #from fact_order_itmes
        F.col("fot.id").alias("order_item_id"),
        F.col("fot.order_id"),
        F.col("fot.inventory_item_id"),
        F.col("fot.status").alias("item_status"),
        F.col("fot.created_at"),
        F.col("fot.shipped_at"),
        F.col('fot.delivered_at'),
        F.col("fot.returned_at"),
        F.col("fot.sale_price")
    )

)

display(sales_mart.limit(10))

# COMMAND ----------

mart_table = f"{gold_schema}.sales_mart"

sales_mart.write\
    .format("delta")\
    .mode("overwrite")\
    .saveAsTable(mart_table)

print(f"sales mart created", spark.table(mart_table).count())


# COMMAND ----------

# MAGIC %md
# MAGIC ### Customer Mart

# COMMAND ----------

from pyspark.sql import functions as F 

dim_users_df = spark.table(F"{gold_schema}.dim_users")

fact_orders_df = spark.table(F"{gold_schema}.fact_orders")

fact_order_items_df = spark.table(F"{gold_schema}.fact_order_items")

# COMMAND ----------

fact_orders_df.groupBy("status").count().orderBy("status").show()

fact_order_items_df.groupBy("status").count().orderBy("status").show()

# COMMAND ----------

order_metrics = (
    fact_orders_df
    .groupBy("user_id")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),

        F.countDistinct(
            F.when(F.col("status") == "Complete", F.col("order_id"))
        ).alias("completed_orders"),

        F.countDistinct(
            F.when(F.col("status")=="Shipped", F.col("order_id"))
        ).alias("shipped_orders"),

        F.countDistinct(
            F.when(F.col("status") == "Returned", F.col("order_id"))
        ).alias("returned_orders"),

        F.countDistinct(
            F.when(F.col("status") == "Cancelled", F.col("order_id"))
        ).alias("cancelled_orders"),

        F.countDistinct(
            F.when(F.col("status") == "Processing", F.col("order_id"))
        ).alias("processing_orders"),

        F.min(
            F.when(
                F.col("status").isin("Complete", "Shipped"),
                F.col("created_at")
            )
            ).alias("first_purchase_at"),

            F.max(
                F.when(
                    F.col("status").isin("Complete", "Shipped"),
                    F.col("created_at")
                )
            ).alias("latest_purchase_at")
        )
)
display(order_metrics.limit(10))

# COMMAND ----------

item_metrics = (
    fact_order_items_df
    .groupBy("user_id")
    .agg(
        F.count("*").alias("total_order_items"),

        F.count(
            F.when(
                F.col("status").isin("Complete", "Shipped"), 1
            )
        ).alias("items_purchased"),

        F.count(
            F.when(F.col("status") == "Returned", 1)
        ).alias("returned_items"),

        F.count(
            F.when(F.col("status") == "Cancelled", 1)
        ).alias("cancelled_items"),

        F.countDistinct(
            F.when(
                F.col("status").isin("Complete", "Shipped"),
                F.col("product_id")
            )
        ).alias("distinct_products_purchased"),

        F.sum(
            F.when(
                F.col("status").isin("Complete", "Shipped"),
                F.col("sale_price")
            ).otherwise(F.lit(0).cast("decimal(18,2)"))
        ).alias("total_spending"),

        F.countDistinct(
            F.when(
                F.col("status").isin("Complete", "Shipped"),
                F.col("order_id")
            )
        ).alias("purchase_order_count")
    )
)

display(item_metrics.limit(10))

# COMMAND ----------

customer_mart = (
    dim_users_df.alias("du")

    .join(
        order_metrics.alias("om"),
        F.col("du.user_id") == F.col("om.user_id"),
        "left"
    )

    .join(
        item_metrics.alias("im"),
        F.col("du.user_id") == F.col("im.user_id"),
        "left"
    )

    .select(
        # Customer details
        F.col("du.user_id").alias("customer_id"),
        F.col("du.full_name"),
        F.col("du.email"),
        F.col("du.age"),
        F.col("du.gender"),
        F.col("du.country"),
        F.col("du.city"),
        F.col("du.traffic_source"),

        # Order metrics
        F.coalesce(F.col("om.total_orders"), F.lit(0)).alias("total_orders"),
        F.coalesce(F.col("om.completed_orders"), F.lit(0)).alias("completed_orders"),
        F.coalesce(F.col("om.shipped_orders"), F.lit(0)).alias("shipped_orders"),
        F.coalesce(F.col("om.cancelled_orders"), F.lit(0)).alias("cancelled_orders"),
        F.coalesce(F.col("om.returned_orders"), F.lit(0)).alias("returned_orders"),
        F.coalesce(F.col("om.processing_orders"), F.lit(0)).alias("processing_orders"),
        F.col("om.first_purchase_at"),
        F.col("om.latest_purchase_at"),

        # Item metrics
        F.coalesce(F.col("im.total_order_items"), F.lit(0)).alias("total_order_items"),
        F.coalesce(F.col("im.items_purchased"), F.lit(0)).alias("items_purchased"),
        F.coalesce(F.col("im.returned_items"), F.lit(0)).alias("returned_items"),
        F.coalesce(F.col("im.cancelled_items"), F.lit(0)).alias("cancelled_items"),
        F.coalesce(F.col("im.distinct_products_purchased"), F.lit(0)).alias("distinct_products_purchased"),
        F.coalesce(F.col("im.total_spending"), F.lit(0)).alias("total_spending"),
        F.coalesce(F.col("im.purchase_order_count"), F.lit(0)).alias("purchase_order_count"),

        # Derived metric    
        F.when(
        F.coalesce(F.col("im.purchase_order_count"), F.lit(0)) > 0,
        F.round(
        F.col("im.total_spending") / F.col("im.purchase_order_count"),
        2
    )
).otherwise(F.lit(0)).alias("average_order_value")
    )
)

display(customer_mart.limit(10))

# COMMAND ----------

customer_mart.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecom_databricks.gold.customer_mart")

print(f"customert mart in completed")

# COMMAND ----------


# Databricks notebook source
# MAGIC %md
# MAGIC

# COMMAND ----------

df = spark.readStream.format("cloudfiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", "/Volumes/nyctaxi/bronze/sources yellow_tripdata_2024-01/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode", "rescue")\
    .load("/Volumes/nyctaxi/bronze/sources/yellow_tripdata_2024-01/")


# COMMAND ----------


# Databricks notebook source
# MAGIC %run "/Workspace/Users/ravisprofile0099@outlook.com/Config_File"

# COMMAND ----------

# MAGIC %md
# MAGIC #Catalog and Schema Creation

# COMMAND ----------

# DBTITLE 1,Create Catalog with Managed Location
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS kfed
# MAGIC MANAGED LOCATION 'abfss://unitymetastore@kfedstorageaccount.dfs.core.windows.net/Catalog';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS kfed.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS kfed.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS kfed.gold;

# COMMAND ----------

# Read source CSV raw files from ADLS Gen2 and write into Bronze managed Delta tables in Unity Catalog

customers_bronze = (spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("abfss://raw@kfedstorageaccount.dfs.core.windows.net/customers.csv"))
customers_bronze.write.format("delta").mode("overwrite").saveAsTable("kfed.bronze.customers")


order_items_bronze = (spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("abfss://raw@kfedstorageaccount.dfs.core.windows.net/order_items.csv"))
order_items_bronze.write.format("delta").mode("overwrite").saveAsTable("kfed.bronze.order_items")


orders_bronze = (spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("abfss://raw@kfedstorageaccount.dfs.core.windows.net/orders.csv"))
orders_bronze.write.format("delta").mode("overwrite").saveAsTable("kfed.bronze.orders")


products_bronze = (spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("abfss://raw@kfedstorageaccount.dfs.core.windows.net/products.csv"))
products_bronze.write.format("delta").mode("overwrite").saveAsTable("kfed.bronze.products")
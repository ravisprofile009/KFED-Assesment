# Databricks notebook source
#Import statements
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# COMMAND ----------

# MAGIC %run "/Workspace/Users/ravisprofile0099@outlook.com/3_Reusable_Functions"

# COMMAND ----------

# Read the Bronze Delta tables for Audit processing
customers_df = spark.table("kfed.bronze.customers")
products_df = spark.table("kfed.bronze.products")
orders_df = spark.table("kfed.bronze.orders")
order_items_df = spark.table("kfed.bronze.order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC # Part A — Step 1: Source Data Profiling

# COMMAND ----------

# Profile all source tables for row count, columns, duplicates, and null/blank values
profile_table(customers_df, "customers")
profile_table(products_df, "products")
profile_table(orders_df, "orders")
profile_table(order_items_df, "order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC # Part A — Step 2: Check key duplicates

# COMMAND ----------

# DBTITLE 1,customers
# Check for duplicate customer IDs in the customers table
check_duplicate_keys(customers_df, "customers", "customer_id")

# COMMAND ----------

# DBTITLE 1,products
# Check for duplicate product IDs in the products table
check_duplicate_keys(products_df, "products", "product_id")

# COMMAND ----------

# DBTITLE 1,orders
# Check for duplicate order IDs in the orders table
check_duplicate_keys(orders_df, "orders", "order_id")

# COMMAND ----------

# DBTITLE 1,order_items
# Check for duplicate order item IDs in the order_items table
check_duplicate_keys(order_items_df, "order_items", "order_item_id")

# COMMAND ----------

# MAGIC %md
# MAGIC # Part A — Step 3: Check categorical values

# COMMAND ----------

# DBTITLE 1,Customers
# Customers Check the distinct values in the region column and their record counts
customers_df.groupBy("region").count().orderBy("region").display()

# COMMAND ----------

# DBTITLE 1,products
#Check the distinct values in the category column and their record counts
products_df.groupBy("category").count().orderBy("category").display()

# COMMAND ----------

# DBTITLE 1,products
# Check the distinct values in the active_flag column and their record counts
products_df.groupBy("active_flag").count().orderBy("active_flag").display()

# COMMAND ----------

# DBTITLE 1,orders
#Check the distinct values in the status column and their record counts
orders_df.groupBy("status").count().orderBy("status").display()

# COMMAND ----------

# DBTITLE 1,orders
# Check the distinct values in the channel column and their record counts
orders_df.groupBy("channel").count().orderBy("channel").display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Part A — Step 4: Check dates

# COMMAND ----------

#Check signup_date format and count records for each format
customers_df.select(
            F.when(F.to_date("signup_date", "yyyy-MM-dd").isNotNull(), "YYYY-MM-DD")
            .when(F.to_date("signup_date", "dd/MM/yyyy").isNotNull(), "DD/MM/YYYY")
            .when(F.to_date("signup_date", "MMMM dd, yyyy").isNotNull(), "Month DD, YYYY")
            .otherwise("Other / Invalid")
            .alias("date_format")).groupBy("date_format").count().display()

# COMMAND ----------

#Check order_date format and count records for each format
orders_df.select(
    F.when(F.to_date("order_date", "yyyy-MM-dd").isNotNull(), "YYYY-MM-DD")
     .when(F.to_date("order_date", "dd/MM/yyyy").isNotNull(), "DD/MM/YYYY")
     .when(F.to_date("order_date", "MMMM dd, yyyy").isNotNull(), "Month DD, YYYY")
     .otherwise("Other / Invalid")
     .alias("date_format")
).groupBy("date_format").count().display()


# COMMAND ----------

# DBTITLE 1,Duplicate customer IDs
# Count duplicate customer IDs
customers_df.groupBy("customer_id").count().filter(F.col("count") > 1
        ).agg(F.sum("count").alias("duplicate_records")).display()

# COMMAND ----------

# DBTITLE 1,duplicate product IDs
# Count duplicate product IDs
products_df.groupBy("product_id").count().filter(F.col("count") > 1
).agg(F.sum("count").alias("duplicate_records")).display()

# COMMAND ----------

# DBTITLE 1,duplicate order IDs
# Count duplicate order IDs
orders_df.groupBy("order_id").count().filter(    F.col("count") > 1
).agg(F.sum("count").alias("duplicate_records")).display()

# COMMAND ----------

# DBTITLE 1,duplicate order-item IDs
# Count duplicate order-item IDs
order_items_df.groupBy("order_item_id").count().filter(F.col("count") > 1
).agg(F.sum("count").alias("duplicate_records")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Part A — Step 5: Check prices

# COMMAND ----------

# DBTITLE 1,products
# Clean unit_price by removing currency symbols, USD and commas, then convert to numeric
products_price_check = products_df.withColumn("price_numeric",
    F.regexp_replace(F.trim(F.col("unit_price")), r"(?i)(USD|[$€£,])", "")
    .cast("double"))

# Display invalid prices: non-numeric, blank, or negative values
products_price_check.filter(F.col("price_numeric").isNull() | (F.col("price_numeric") < 0)).display()

# COMMAND ----------

# DBTITLE 1,orders

# products_df Clean unit_price by removing currency symbols, USD and commas then convert to numeric
order_items_price_check = order_items_df.withColumn("price_numeric",
    F.regexp_replace(F.trim(F.col("unit_price")), r"(?i)(USD|[$€£,])", "")
    .cast("double"))

# Display invalid prices non-numeric, blank, or negative values
order_items_price_check.filter(F.col("price_numeric").isNull() | (F.col("price_numeric") < 0)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Part A — Step 6: Check quantity

# COMMAND ----------

# DBTITLE 1,order_items
# Identify records where quantity is Null, non-numeric, Zero, and Negative
order_items_df.filter(F.col("quantity").cast("double").isNull() | (F.col("quantity").cast("double") <= 0)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Part A — Step 7: Check discount

# COMMAND ----------

# DBTITLE 1,order_items
# Identify records where discount_pct is Null or non-numeric
# Less than 0 and Greater than 1
# Valid discount_pct values should be between 0 and 1

order_items_df.filter(F.col("discount_pct").cast("double").isNull() |
    (F.col("discount_pct").cast("double") < 0) |
    (F.col("discount_pct").cast("double") > 1)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Part A — Step 8: Check orphan foreign keys

# COMMAND ----------

# DBTITLE 1,Orders - Customers
# Identify orders whose customer_id does not exist in the customers table
orphan_orders = orders_df.join(customers_df.select("customer_id").dropDuplicates(),
    on="customer_id", how="left_anti")

# Count the number of orphan orders
print("Orphan orders:", orphan_orders.count())

orphan_orders.display()

# COMMAND ----------

# DBTITLE 1,Order Items - Orders
# Identify order items whose order_id does not exist in the orders table
orphan_items_orders = order_items_df.join(orders_df.select("order_id").dropDuplicates(),
    on="order_id", how="left_anti")

# Count the number of orphan orders
print("Order items with unknown order:", orphan_items_orders.count())

display(orphan_items_orders)

# COMMAND ----------

# DBTITLE 1,Invalid product prices
# Count products with NULL, non-numeric, or negative prices
products_price_check.filter(F.col("price_numeric").isNull() | (F.col("price_numeric") < 0)).count()

# COMMAND ----------

# DBTITLE 1,Invalid order-item prices
# Count order items with NULL, non-numeric, or negative prices.
order_items_price_check.filter(F.col("price_numeric").isNull() | (F.col("price_numeric") < 0)).count()

# COMMAND ----------

# DBTITLE 1,Invalid quantity
# Count order items with NULL, non-numeric, zero, or negative quantity.
order_items_df.filter(F.col("quantity").cast("double").isNull() | (F.col("quantity").cast("double") <= 0)).count()

# COMMAND ----------

# DBTITLE 1,Invalid discount
# Count order items with NULL, non-numeric, negative, or greater_than_1 discount
order_items_df.filter(F.col("discount_pct").cast("double").isNull() |
    (F.col("discount_pct").cast("double") < 0) |
    (F.col("discount_pct").cast("double") > 1)).count()

# COMMAND ----------

# DBTITLE 1,NULL email
# Count customers with missing email values
customers_df.filter(F.col("email").isNull() | (F.trim(F.col("email")) == "")).count()
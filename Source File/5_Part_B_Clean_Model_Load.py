# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# COMMAND ----------

# MAGIC %run "/Workspace/Users/ravisprofile0099@outlook.com/3_Reusable_Functions"

# COMMAND ----------

# MAGIC %md
# MAGIC #Part B - Clean, Model, transformation & Load
# MAGIC

# COMMAND ----------

# Read the Bronze Delta tables for cleaning and transformation
customers_df = spark.table("kfed.bronze.customers")
products_df = spark.table("kfed.bronze.products")
orders_df = spark.table("kfed.bronze.orders")
order_items_df = spark.table("kfed.bronze.order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC #Part B string-value trimming

# COMMAND ----------

# Apply string-value trimming to all four assessment tables
customers_df = trim_string_columns(customers_df)
products_df = trim_string_columns(products_df)
orders_df = trim_string_columns(orders_df)
order_items_df = trim_string_columns(order_items_df)

# COMMAND ----------

# Remove exact duplicate rows
customers_silver = customers_df.dropDuplicates()
products_silver = products_df.dropDuplicates()
orders_silver = orders_df.dropDuplicates()
order_items_silver = order_items_df.dropDuplicates()

# COMMAND ----------

# DBTITLE 1,customers_silver
# Define a mapping between inconsistent/incorrect region values
region_mapping = {
    "east": "EAST",
    "west": "WEST",
    "wst": "WEST",
    "north": "NORTH",
    "nrth": "NORTH",
    "south": "SOUTH",
    "central": "CENTRAL",
    "centeral": "CENTRAL"}

# Convert the Python dictionary into a Spark map expression
region_map_expr = F.create_map(
    *[x for pair in region_mapping.items() for x in (
        F.lit(pair[0]), F.lit(pair[1])
    )]
)

# Normalize the region column using the mapping after converting values to lowercase
customers_silver = customers_silver.withColumn("region",
    region_map_expr[F.lower(F.col("region"))]
)

# COMMAND ----------

# DBTITLE 1,products_silver
# Define a mapping between inconsistent/incorrect region canonical values
category_mapping = {
    "apparel": "APPAREL",
    "aparel": "APPAREL",
    "electronics": "ELECTRONICS",
    "electronic": "ELECTRONICS",
    "home & kitchen": "HOME & KITCHEN",
    "home&kitchen": "HOME & KITCHEN",
    "home and kitchen": "HOME & KITCHEN",
    "office supplies": "OFFICE SUPPLIES",
    "office supply": "OFFICE SUPPLIES",
    "sports & outdoors": "SPORTS & OUTDOORS",
    "sports&outdoors": "SPORTS & OUTDOORS",
    "sports and outdoors": "SPORTS & OUTDOORS"
}

# Convert the Python dictionary into a Spark map expression
category_map_expr = F.create_map(
    *[x for pair in category_mapping.items() for x in (
        F.lit(pair[0]), F.lit(pair[1])
    )]
)

# Normalize the category column using the mapping after converting values to lowercase
products_silver = products_silver.withColumn(
    "category",
    category_map_expr[F.lower(F.col("category"))]
)

# COMMAND ----------

# DBTITLE 1,orders_silver
# Define a mapping between inconsistent/incorrect region canonical values
status_mapping = {
    "placed": "PLACED",
    "delivered": "DELIVERED",
    "returned": "RETURNED",
    "cancelled": "CANCELLED",
    "canceled": "CANCELLED",
    "shipped": "SHIPPED",
    "shiped": "SHIPPED"
}

# Convert the Python dictionary into a Spark map expression
status_map_expr = F.create_map(
    *[x for pair in status_mapping.items() for x in (
        F.lit(pair[0]), F.lit(pair[1])
    )]
)

# Normalize the status column using the mapping after converting values to lowercase
orders_silver = orders_silver.withColumn(
    "status",
    status_map_expr[F.lower(F.col("status"))]
)

# COMMAND ----------

# Normalize active_flag values into Boolean True/False map unrecognized values to NULL
products_silver = products_silver.withColumn("active_flag",
    F.when(F.lower(F.col("active_flag")).isin("y", "yes", "true", "1"), F.lit(True))
    .when(F.lower(F.col("active_flag")).isin("n", "no", "false", "0"), F.lit(False))
    .otherwise(None))

# COMMAND ----------

# Standardize signup_date and order_date to Spark DateType (ISO YYYY-MM-DD)
customers_silver = customers_silver.withColumn("signup_date", parse_date("signup_date"))
orders_silver = orders_silver.withColumn("order_date", parse_date("order_date"))

# customers_silver.select('signup_date').display()
# orders_silver.select('order_date').display()

# COMMAND ----------

# Standardize unit_price in the products table as Decimal(18,2)
products_silver = products_silver.withColumn("unit_price", clean_price("unit_price"))
order_items_silver = order_items_silver.withColumn("unit_price", clean_price("unit_price"))

# COMMAND ----------

order_items_silver.printSchema()

# COMMAND ----------

# Convert quantity and discount_pct to the required numeric data types
order_items_silver = (order_items_silver
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("discount_pct", F.col("discount_pct").cast("double")))

# COMMAND ----------

# MAGIC %md
# MAGIC #Quarantine invalid records

# COMMAND ----------

#Invalid order dates
orders_quarantine = orders_silver.filter(F.col("order_date").isNull())

# Keep only valid order_date into the Silver layer
orders_silver = orders_silver.filter(F.col("order_date").isNotNull())

# COMMAND ----------

#Invalid product prices
products_quarantine = products_silver.filter(F.col("unit_price").isNull() | (F.col("unit_price") < 0))

# Keep only valid unit_price into the Silver layer
products_silver = products_silver.filter(F.col("unit_price").isNotNull() & (F.col("unit_price") >= 0))
products_quarantine.display()

# COMMAND ----------

# valid order-item records based on price, quantity, and discount rules
valid_order_items = (F.col("unit_price").isNotNull() &
    (F.col("unit_price") >= 0) &
    F.col("quantity").isNotNull() &
    (F.col("quantity") > 0) &
    F.col("discount_pct").isNotNull() &
    F.col("discount_pct").between(0, 1))

# Invalid order-item values
order_items_quarantine = order_items_silver.filter(~valid_order_items)

# Keep only valid unit_price records in the Silver layer
order_items_silver = order_items_silver.filter(valid_order_items)

# COMMAND ----------

# MAGIC %md 
# MAGIC #Orphan columns handling

# COMMAND ----------

# Orders with unknown customer
# Identify orders whose customer_id does not exist in customers
orphan_orders = orders_silver.join(customers_silver.select("customer_id").dropDuplicates(),
    "customer_id", "left_anti")

# Keep only orders whose customer_id exists in customers
orders_silver = orders_silver.join(customers_silver.select("customer_id").dropDuplicates(),
    "customer_id", "left_semi")

# COMMAND ----------

# Order items with unknown order
# Identify order items whose order_id does not exist in orders
orphan_items_order = order_items_silver.join(orders_silver.select("order_id").dropDuplicates(),
    "order_id", "left_anti")

# Keep only order items whose order_id exists in orders
order_items_silver = order_items_silver.join(orders_silver.select("order_id").dropDuplicates(),
    "order_id", "left_semi")

# COMMAND ----------

# Order items with unknown product
# Identify order items whose product_id does not exist in products
orphan_items_product = order_items_silver.join(products_silver.select("product_id").dropDuplicates(),
    "product_id", "left_anti")

# Keep only order items whose product_id exists in products
order_items_silver = order_items_silver.join(products_silver.select("product_id").dropDuplicates(),
    "product_id", "left_semi")

# COMMAND ----------

print("Orphan orders:", orphan_orders.count())
print("Order items with unknown order:", orphan_items_order.count())
print("Order items with unknown product:", orphan_items_product.count())

# COMMAND ----------

# Write all Silver DataFrames as managed Delta tables in Unity Catalog under the kfed.silver schema
customers_silver.write.format("delta").mode("overwrite").saveAsTable("kfed.silver.customers")
order_items_silver.write.format("delta").mode("overwrite").saveAsTable("kfed.silver.order_items")
orders_silver.write.format("delta").mode("overwrite").saveAsTable("kfed.silver.orders")
products_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("kfed.silver.products")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.silver.customers

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.silver.order_items

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.silver.orders

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.silver.products
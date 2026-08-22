# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# Read the Silver Delta tables for processing
customers_silver = spark.table("kfed.silver.customers")
products_silver = spark.table("kfed.silver.products")
orders_silver = spark.table("kfed.silver.orders")
order_items_silver = spark.table("kfed.silver.order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC #Gold transformations

# COMMAND ----------

# DBTITLE 1,fact_order_items
# Create the Gold order-item table by combining order-item, order, and product details
fact_order_items = order_items_silver.join(
    orders_silver.select("order_id", "customer_id", "order_date", "status", "channel"),
    on="order_id", how="inner")

fact_order_items = fact_order_items.join(
    products_silver.select("product_id", "product_name", "category"),
    on="product_id", how="inner")

fact_order_items.display()

# COMMAND ----------

# DBTITLE 1,fact_orders
# Create the Gold order table by adding customer details
fact_orders = orders_silver.join(
    customers_silver.select("customer_id", "customer_name", "region", "segment"),
    on="customer_id", how="inner")
display(fact_orders)

# COMMAND ----------

# DBTITLE 1,dim_date
# Find the minimum and maximum order dates to define the date dimension range
date_range = orders_silver.select(
    F.min("order_date").alias("min_date"),
    F.max("order_date").alias("max_date")
    ).first()

# Create a continuous list of dates from the minimum to maximum order date
dim_date = spark.sql(f"""SELECT explode(sequence(
            to_date('{date_range["min_date"]}'),
            to_date('{date_range["max_date"]}'),
            interval 1 day)) AS date""")

# Create the date dimension with standard calendar attributes
dim_date = dim_date.select("date",
    F.year("date").alias("year"),
    F.month("date").alias("month"),
    # F.month("date").alias("month_number"),
    F.dayofmonth("date").alias("day"),
    F.dayofweek("date").alias("day_of_week"),
    F.date_format("date", "MMMM").alias("month_name"),
    F.date_format("date", "EEEE").alias("day_name"))

# COMMAND ----------

# Check that the date dimension does not contain NULL dates
dim_date.filter(F.col("date").isNull()).display()

# COMMAND ----------

# Check that each date appears only once in the date dimension
dim_date.groupBy("date").count().filter(F.col("count") > 1).display()

# COMMAND ----------

# DBTITLE 1,snapshot date
# Set the fixed snapshot date
snapshot_date = F.to_date(F.lit("2026-08-15"))

# Calculate the start date for the trailing 90-day period
start_date = F.date_sub(snapshot_date, 89)
fact_orders_snapshot = fact_orders.filter(F.col("order_date") <= snapshot_date)

# Keep only order items available up to the snapshot date
fact_order_items_snapshot = fact_order_items.filter(F.col("order_date") <= snapshot_date)

# COMMAND ----------

# DBTITLE 1,net_order_value
# Calculate net order value by summing the net value of all line items for each order
net_order_value = fact_order_items_snapshot.groupBy("order_id").agg(F.sum(
        F.col("quantity") *
        F.col("unit_price") *
        (1 - F.col("discount_pct"))
        ).alias("net_order_value"))

# Add net order value to the snapshot order table
fact_orders_snapshot = fact_orders_snapshot.join(net_order_value,
    on="order_id", how="left")

fact_orders_snapshot.select("order_id", "net_order_value").display()

# COMMAND ----------

# DBTITLE 1,is_fulfilled
# orders as fulfilled when the order status is delivered
fact_orders_snapshot = fact_orders_snapshot.withColumn("is_fulfilled",
                     F.col("status") == "DELIVERED")

# Check the fulfillment status for each order
fact_orders_snapshot.select("order_id", "status", "is_fulfilled").display()

# COMMAND ----------

# DBTITLE 1,category trailing 90 days
# Revenue by category - trailing 90 days
# Filter order items to orders placed during the trailing 90-day period
trailing_90_days = fact_order_items_snapshot.filter(
    (F.col("order_date") >= start_date) &
    (F.col("order_date") <= snapshot_date))

# Calculate total revenue for each product category
revenue_by_category = trailing_90_days.groupBy("category").agg(
    F.sum(F.col("quantity") *
        F.col("unit_price") *
        (1 - F.col("discount_pct"))
    ).alias("revenue")).orderBy(F.desc("revenue"))

revenue_by_category.display()

# COMMAND ----------

# DBTITLE 1,region trailing 90 days
# Revenue by region — trailing 90 days
# Add customer region to the trailing 90-day order items

trailing_90_days_region = trailing_90_days.join(
    fact_orders_snapshot.select("order_id", "region"),
    on="order_id", how="inner")

# Calculate total revenue for each customer region.
revenue_by_region = trailing_90_days_region.groupBy("region").agg(
    F.sum(F.col("quantity") *
        F.col("unit_price") *
        (1 - F.col("discount_pct"))
    ).alias("revenue")).orderBy(F.desc("revenue"))

revenue_by_region.display()

# COMMAND ----------

# DBTITLE 1,top_10_customers
# Exclude cancelled and returned orders from customer revenue ranking
top_10_customers = fact_orders_snapshot.filter(~F.col("status").isin("CANCELLED", "RETURNED")
                    ).groupBy("customer_id", "customer_name"
                    ).agg(F.sum("net_order_value").alias("net_order_value")
                    ).orderBy(F.desc("net_order_value")).limit(10)

top_10_customers.display()

# COMMAND ----------

# DBTITLE 1,fulfillment rate by channel
# Canceled orders from the fulfillment-rate calculation
fulfillment_rate = fact_orders_snapshot.filter(F.col("status") != "CANCELLED"
                ).groupBy("channel"
                ).agg(F.sum(F.when(F.col("is_fulfilled"), 1).otherwise(0)
                    ).alias("delivered_orders"),
                    F.count("*").alias("total_orders")
                ).withColumn("fulfillment_rate",
                    F.round(F.col("delivered_orders") /
                        F.col("total_orders") * 100, 2)
                ).orderBy("channel")

fulfillment_rate.display()

# COMMAND ----------

# Use the snapshot order data as the final Gold order table
fact_orders = fact_orders_snapshot

# fact_orders.select("order_id", "customer_id", "order_date", "status", "channel", "region", "segment", "net_order_value", "is_fulfilled").display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Pre-Load Sanity Checks for the Gold Layer

# COMMAND ----------

# Check that order_id is unique in the Gold order table
fact_orders.groupBy("order_id").count().filter(F.col("count") > 1).display()

# COMMAND ----------

# DBTITLE 1,fact_orders
# Check how many orders have a NULL order value.
fact_orders.filter(F.col("net_order_value").isNull()).count()

# COMMAND ----------

# DBTITLE 1,fact_orders
# Check how many orders have a negative order value
fact_orders.filter(F.col("net_order_value") < 0).count()

# COMMAND ----------

# DBTITLE 1,fact_orders
# Check duplicates
fact_orders.groupBy("order_id").count().filter(F.col("count") > 1).display()

# COMMAND ----------

# DBTITLE 1,is_fulfilled
# Check that delivered orders are marked as fulfilled
fact_orders.filter((F.col("status") == "DELIVERED") &
    (F.col("is_fulfilled") != True)).display()

# COMMAND ----------

# DBTITLE 1,fact_order_items
# Check duplicates order-item Id's are unique in the Gold order-item table
fact_order_items.groupBy("order_item_id").count().filter(F.col("count") > 1).display()

# COMMAND ----------

# DBTITLE 1,dim_date
# Check that each date appears only once in the date dimension
dim_date.groupBy("date").count().filter(F.col("count") > 1).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Write Data to the Gold Layer

# COMMAND ----------

# Write all final dataFrames as managed delta tables in Unity Catalog under the kfed.gold schema
fact_order_items.write.format("delta").mode("overwrite").saveAsTable("kfed.gold.fact_order_items")
fact_orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("kfed.gold.fact_orders")
dim_date.write.format("delta").mode("overwrite").saveAsTable("kfed.gold.dim_date")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.gold.fact_order_items

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.gold.fact_orders

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kfed.gold.dim_date
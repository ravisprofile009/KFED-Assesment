# Databricks notebook source
# MAGIC %run "/Workspace/Users/ravisprofile0099@outlook.com/1_Config"

# COMMAND ----------

# DBTITLE 1,CSV reader
# Read CSV files from the given path
def read_csv_file(file_path):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(file_path)
    )

# COMMAND ----------

# Profile each table for row count, columns, duplicates, and null/blank values
def profile_table(df, table_name):
    print(f"========== {table_name} ==========")
    
    # Row count
    print(f"Row count: {df.count()}")
    
    # Column names
    print(f"Columns: {df.columns}")
    
    # Duplicate row count
    print(f"Duplicate rows: {df.count() - df.dropDuplicates().count()}")
    
    # Null / blank value count
    print("\nNull / blank counts:")
    null_blank_found = False
    for c in df.columns:
        count = df.filter(
            F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
        ).count()
        
        if count > 0:
            print(f"{c}: {count}")
            null_blank_found = True
    
    # Print 0 when no null / blank values are found
    if not null_blank_found:
        print("0")

# COMMAND ----------

# Check for duplicate values in the specified key column
def check_duplicate_keys(df, table_name, key_column):
    result = (
        df.groupBy(key_column)
        .count()
        .filter(F.col("count") > 1)
        .orderBy(F.desc("count")))
    
    print(f"===== {table_name}.{key_column} duplicate keys =====")
    display(result)

# COMMAND ----------

# Standardize string values by removing leading and trailing spaces
def trim_string_columns(df):
    for field in df.schema.fields:
        # Apply trim only to columns whose data type is StringType.
        if isinstance(field.dataType, StringType):
            df = df.withColumn(
                field.name,
                F.trim(F.col(field.name)))
    return df

# COMMAND ----------

# Parse supported source date formats and standardize to ISO (YYYY-MM-DD)
def parse_date(column):
    return F.coalesce(
        F.to_date(F.col(column), "yyyy-MM-dd"),
        F.to_date(F.col(column), "dd/MM/yyyy"),
        F.to_date(F.col(column), "dd-MM-yyyy"),
        F.to_date(F.col(column), "MMMM dd, yyyy")
    )

# COMMAND ----------

# Clean currency-formatted price values and convert them to Decimal(18,2)
def clean_price(column):
    return F.regexp_replace(
        F.trim(F.col(column)),
        r"(?i)(USD|[$€£,])",
        ""
    ).cast("decimal(18,2)")
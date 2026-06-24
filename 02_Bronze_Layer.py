# Databricks notebook source
# DBTITLE 1,Setup - Create Database Schema
# Create schema for the pipeline
spark.sql("CREATE SCHEMA IF NOT EXISTS ecommerce_pipeline")
spark.sql("USE ecommerce_pipeline")

print("✅ Schema 'ecommerce_pipeline' created and set as default")

# COMMAND ----------

# DBTITLE 1,Bronze - Ingest Orders
# Load raw orders data into Bronze layer
df_orders_raw = spark.table("dbacademy.default.orders_50000")

# Write to Bronze Delta table
(df_orders_raw
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.bronze_orders"))
 
print(f"✅ Bronze Orders loaded: {df_orders_raw.count():,} records")
display(df_orders_raw.limit(5))

# COMMAND ----------

# DBTITLE 1,Bronze - Ingest Products
# Load raw products data into Bronze layer
df_products_raw = spark.table("dbacademy.default.products_200")

# Write to Bronze Delta table
(df_products_raw
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.bronze_products"))

print(f"✅ Bronze Products loaded: {df_products_raw.count():,} records")
display(df_products_raw.limit(5))

# COMMAND ----------

# DBTITLE 1,Create Sample Incremental Data
from datetime import date

# Simulate new/updated orders for incremental load
incremental_data = [
    # New orders
    ("O050001", "C10001", "P0001", date(2026, 6, 22), 5, 1200.00),
    ("O050002", "C10002", "P0005", date(2026, 6, 22), 3, 850.50),
    ("O050003", "C10003", "P0010", date(2026, 6, 22), 2, 450.75),
    # Updated order (existing order_id with new quantity/price)
    ("O000001", "C05465", "P0198", date(2025, 1, 4), 5, 1500.00),  # Original had qty=3, price=1276.04
]

incremental_df = spark.createDataFrame(
    incremental_data,
    schema="order_id STRING, customer_id STRING, product_id STRING, order_date DATE, quantity BIGINT, price DOUBLE"
)

print("✅ Incremental data created")
print(f"📦 New orders: 3 | Updated orders: 1")
display(incremental_df)

# COMMAND ----------

# DBTITLE 1,Execute Delta Merge Operation
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# Read target Delta table
target_table = DeltaTable.forName(spark, "ecommerce_pipeline.bronze_orders")

# Prepare source data
source_df = incremental_df

# Get counts before merge
count_before = spark.table("ecommerce_pipeline.bronze_orders").count()

# Execute MERGE operation
(target_table.alias("target")
    .merge(
        source_df.alias("source"),
        "target.order_id = source.order_id"  # Match condition
    )
    .whenMatchedUpdate(set={
        "quantity": "source.quantity",
        "price": "source.price"
    })
    .whenNotMatchedInsert(values={
        "order_id": "source.order_id",
        "customer_id": "source.customer_id",
        "product_id": "source.product_id",
        "order_date": "source.order_date",
        "quantity": "source.quantity",
        "price": "source.price"
    })
    .execute()
)

# Get counts after merge
count_after = spark.table("ecommerce_pipeline.bronze_orders").count()
records_added = count_after - count_before

print("✅ Delta Merge completed successfully")
print(f"\n📊 Merge Statistics:")
print(f"  Records before: {count_before:,}")
print(f"  Records after: {count_after:,}")
print(f"  New records inserted: {records_added}")
print(f"  Records updated: {len(incremental_data) - records_added}")

# Verify the merged data
print("\n🔍 Verifying merged records:")
merged_orders = spark.table("ecommerce_pipeline.bronze_orders").filter(
    F.col("order_id").isin(["O050001", "O050002", "O050003", "O000001"])
)
display(merged_orders)

# COMMAND ----------

# DBTITLE 1,Demonstrate Time Travel
# View Delta table history
history_df = spark.sql("DESCRIBE HISTORY ecommerce_pipeline.bronze_orders")
print("📜 Delta Table History:")
display(history_df.select("version", "timestamp", "operation", "operationMetrics").limit(5))

# Query previous version (before merge)
print("\n🔙 Querying version 0 (before merge):")
df_version_0 = spark.read.format("delta").option("versionAsOf", 0).table("ecommerce_pipeline.bronze_orders")
print(f"Version 0 count: {df_version_0.count():,}")

# Query current version
df_current = spark.table("ecommerce_pipeline.bronze_orders")
print(f"Current version count: {df_current.count():,}")
print(f"Difference: {df_current.count() - df_version_0.count()} new records")

# COMMAND ----------



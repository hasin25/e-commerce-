# Databricks notebook source
# DBTITLE 1,Setup - Use Pipeline Schema
# Set working schema
spark.sql("USE ecommerce_pipeline")

print("✅ Using schema: ecommerce_pipeline")

# COMMAND ----------

# DBTITLE 1,Silver - Clean and Transform Orders
from pyspark.sql import functions as F

# Read from Bronze
df_orders_bronze = spark.table("ecommerce_pipeline.bronze_orders")

print(f"📥 Bronze orders loaded: {df_orders_bronze.count():,} records")

# Data Quality Transformations
df_orders_clean = (df_orders_bronze
    # Remove duplicates based on order_id
    .dropDuplicates(["order_id"])
    
    # Handle null values - fill with default values instead of filtering
    .fillna({
        "order_id": "UNKNOWN_ORDER",        # Default for missing order ID
        "product_id": "UNKNOWN_PRODUCT",    # Default for missing product reference
        "customer_id": "UNKNOWN_CUSTOMER",  # Default for missing customer
        "quantity": 1,                       # Assume at least 1 item
        "price": 0.0                         # Default to 0 for missing price
    })
    
    # Calculate sales_amount
    .withColumn("sales_amount", F.col("quantity") * F.col("price"))
    
    # Add data quality timestamp
    .withColumn("processed_date", F.current_timestamp())
    
    # Add data quality flags for imputed values
    .withColumn("is_order_id_imputed", 
                F.when(F.col("order_id") == "UNKNOWN_ORDER", True).otherwise(False))
    .withColumn("is_product_imputed", 
                F.when(F.col("product_id") == "UNKNOWN_PRODUCT", True).otherwise(False))
    .withColumn("is_customer_imputed", 
                F.when(F.col("customer_id") == "UNKNOWN_CUSTOMER", True).otherwise(False))
    .withColumn("is_price_imputed", 
                F.when(F.col("price") == 0.0, True).otherwise(False))
)

print(f"✅ Orders cleaned: {df_orders_clean.count():,} records")
print(f"📊 Duplicates/nulls removed: {df_orders_bronze.count() - df_orders_clean.count()}")
print("\n📄 Data Quality Flags Added:")
print("  • is_order_id_imputed")
print("  • is_product_imputed")
print("  • is_customer_imputed")
print("  • is_price_imputed")

display(df_orders_clean.limit(5))

# COMMAND ----------

# DBTITLE 1,Silver - Enrich with Product Data
# Read products from Bronze
df_products_bronze = spark.table("ecommerce_pipeline.bronze_products")

print(f"📥 Bronze products loaded: {df_products_bronze.count():,} records")

# Remove product duplicates
df_products_clean = df_products_bronze.dropDuplicates(["product_id"])

# Join orders with products for enrichment (LEFT JOIN to keep all orders)
df_orders_enriched = (df_orders_clean
    .join(
        df_products_clean,
        on="product_id",
        how="left"  # Keep all orders even if product not found
    )
    .select(
        "order_id",
        "customer_id",
        "product_id",
        "order_date",
        "quantity",
        "price",
        "sales_amount",
        "category",
        "brand",
        "processed_date",
        "is_order_id_imputed",
        "is_product_imputed",
        "is_customer_imputed",
        "is_price_imputed"
    )
)

print(f"\n✅ Orders enriched with product data")
print(f"  Total records: {df_orders_enriched.count():,}")
print(f"  Columns: {len(df_orders_enriched.columns)}")

display(df_orders_enriched.limit(5))

# COMMAND ----------

# DBTITLE 1,Silver - Write to Delta Table
# Write to Silver Delta table
(df_orders_enriched
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.silver_orders_enriched"))

print("✅ Silver table created: ecommerce_pipeline.silver_orders_enriched")
print(f"  Records: {spark.table('ecommerce_pipeline.silver_orders_enriched').count():,}")

# COMMAND ----------

# DBTITLE 1,Data Quality Report
# Read Silver table for validation
df_silver = spark.table("ecommerce_pipeline.silver_orders_enriched")

print("="*70)
print("SILVER LAYER - DATA QUALITY REPORT")
print("="*70)

# Total records
total_records = df_silver.count()
print(f"\n📊 Total Records: {total_records:,}")

# Imputation statistics
imputed_orders = df_silver.filter(F.col("is_order_id_imputed") == True).count()
imputed_products = df_silver.filter(F.col("is_product_imputed") == True).count()
imputed_customers = df_silver.filter(F.col("is_customer_imputed") == True).count()
imputed_prices = df_silver.filter(F.col("is_price_imputed") == True).count()

print(f"\n📝 Imputation Statistics:")
print(f"  Order IDs imputed: {imputed_orders} ({imputed_orders/total_records*100:.2f}%)")
print(f"  Product IDs imputed: {imputed_products} ({imputed_products/total_records*100:.2f}%)")
print(f"  Customer IDs imputed: {imputed_customers} ({imputed_customers/total_records*100:.2f}%)")
print(f"  Prices imputed: {imputed_prices} ({imputed_prices/total_records*100:.2f}%)")

# Category breakdown
print(f"\n🏷️ Category Distribution:")
category_counts = df_silver.groupBy("category").count().orderBy(F.desc("count"))
display(category_counts)

# Sales summary
print(f"\n💰 Sales Summary:")
total_sales = df_silver.agg(F.sum("sales_amount")).collect()[0][0]
avg_sales = df_silver.agg(F.avg("sales_amount")).collect()[0][0]
print(f"  Total Sales: ${total_sales:,.2f}")
print(f"  Average Order Value: ${avg_sales:,.2f}")

print("\n" + "="*70)
print("✅ DATA QUALITY VALIDATION COMPLETE")
print("="*70)

# COMMAND ----------



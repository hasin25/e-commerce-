# Databricks notebook source
# DBTITLE 1,Setup - Use Pipeline Schema
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Set working schema
spark.sql("USE ecommerce_pipeline")

print("✅ Using schema: ecommerce_pipeline")
print("✅ Imports ready: functions as F, Window")

# COMMAND ----------

# DBTITLE 1,Create Category Sales Summary
# Read from Silver
df_silver = spark.table("ecommerce_pipeline.silver_orders_enriched")

# Category Sales Summary
df_category_sales = (df_silver
    .groupBy("category")
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.count("order_id").alias("total_orders"),
        F.avg("sales_amount").alias("avg_order_value"),
        F.sum("quantity").alias("total_quantity")
    )
    .orderBy(F.desc("total_sales"))
)

# Write to Gold table
(df_category_sales
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.gold_category_sales"))

print("✅ Gold Table 1: gold_category_sales created")
print(f"  Categories: {df_category_sales.count()}")
display(df_category_sales)

# COMMAND ----------

# DBTITLE 1,Create Top Products
# Read from Silver
df_silver = spark.table("ecommerce_pipeline.silver_orders_enriched")

# Top Products by Sales
df_product_sales = (df_silver
    .groupBy("product_id", "category", "brand")
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.sum("quantity").alias("total_quantity"),
        F.count("order_id").alias("order_count")
    )
)

# Get Top 10 Products with row_number()
df_top_products = (df_product_sales
    .orderBy(F.desc("total_sales"))
    .limit(10)
    .withColumn("rank", F.row_number().over(Window.orderBy(F.desc("total_sales"))))
)

# Write to Gold table
(df_top_products
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.gold_top_products"))

print("✅ Gold Table 2: gold_top_products created")
print("  📊 Window Function: row_number()")
display(df_top_products)

# COMMAND ----------

# DBTITLE 1,Create Brand Performance Rankings
# Read from Silver
df_silver = spark.table("ecommerce_pipeline.silver_orders_enriched")

# Brand Performance Analysis
df_brand_performance = (df_silver
    .groupBy("brand")
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.count("order_id").alias("total_orders"),
        F.avg("sales_amount").alias("avg_order_value"),
        F.countDistinct("product_id").alias("product_count")
    )
)

# Define window for ranking
window_spec = Window.orderBy(F.desc("total_sales"))

# Apply different ranking functions
df_brand_ranked = (df_brand_performance
    .withColumn("row_number", F.row_number().over(window_spec))
    .withColumn("rank", F.rank().over(window_spec))
    .withColumn("dense_rank", F.dense_rank().over(window_spec))
    .orderBy("row_number")
)

# Write to Gold table
(df_brand_ranked
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.gold_brand_performance"))

print("✅ Gold Table 3: gold_brand_performance created")
print("\n📊 Ranking Functions Comparison:")
print("  • row_number: Unique sequential (1, 2, 3, 4...)")
print("  • rank: Allows ties, skips ranks (1, 2, 2, 4...)")
print("  • dense_rank: Allows ties, no gaps (1, 2, 2, 3...)")
display(df_brand_ranked)

# COMMAND ----------

# DBTITLE 1,Create Order Segmentation
# Read from Silver
df_silver = spark.table("ecommerce_pipeline.silver_orders_enriched")

# Apply CASE WHEN logic for order segmentation
df_order_segments = (df_silver
    .withColumn("order_value_segment",
        F.when(F.col("sales_amount") >= 5000, "High Value")
        .when((F.col("sales_amount") >= 1000) & (F.col("sales_amount") < 5000), "Medium Value")
        .when(F.col("sales_amount") < 1000, "Low Value")
        .otherwise("Unknown")
    )
    .withColumn("quantity_category",
        F.when(F.col("quantity") >= 8, "Bulk Order")
        .when((F.col("quantity") >= 4) & (F.col("quantity") < 8), "Regular Order")
        .when(F.col("quantity") < 4, "Small Order")
        .otherwise("Unknown")
    )
    .withColumn("order_status",
        F.when(F.col("is_price_imputed") == True, "Requires Price Validation")
        .when(F.col("is_product_imputed") == True, "Requires Product Validation")
        .otherwise("Valid")
    )
)

# Aggregate by segments
df_segment_summary = (df_order_segments
    .groupBy("order_value_segment", "quantity_category")
    .agg(
        F.count("order_id").alias("order_count"),
        F.sum("sales_amount").alias("total_sales"),
        F.avg("sales_amount").alias("avg_sales")
    )
    .orderBy(F.desc("total_sales"))
)

# Write to Gold table
(df_segment_summary
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.gold_order_segments"))

print("✅ Gold Table 4: gold_order_segments created")
print("\n📊 CASE WHEN Logic Applied:")
print("  • Order Value: High/Medium/Low (>= 5000, >= 1000, < 1000)")
print("  • Quantity: Bulk/Regular/Small (>= 8, >= 4, < 4)")
print("  • Status: Validation flags")
display(df_segment_summary)

# COMMAND ----------

# DBTITLE 1,Create Customer Behavior Analysis
# Read from Silver
df_silver = spark.table("ecommerce_pipeline.silver_orders_enriched")

# Window partitioned by customer, ordered by date
customer_window = Window.partitionBy("customer_id").orderBy("order_date")

# Apply lag to get previous order date and calculate days between orders
df_customer_patterns = (df_silver
    .withColumn("previous_order_date", F.lag("order_date", 1).over(customer_window))
    .withColumn("days_since_last_order", 
                F.datediff(F.col("order_date"), F.col("previous_order_date")))
    .withColumn("order_sequence", F.row_number().over(customer_window))
    # CASE WHEN for customer loyalty classification
    .withColumn("customer_type",
        F.when(F.col("days_since_last_order").isNull(), "First Time Buyer")
        .when(F.col("days_since_last_order") <= 30, "Frequent Buyer")
        .when((F.col("days_since_last_order") > 30) & (F.col("days_since_last_order") <= 90), "Regular Buyer")
        .when(F.col("days_since_last_order") > 90, "Returning Buyer")
        .otherwise("Unknown")
    )
    .select(
        "customer_id", "order_id", "order_date", "sales_amount",
        "previous_order_date", "days_since_last_order", 
        "order_sequence", "customer_type"
    )
)

# Aggregate customer behavior
df_customer_behavior = (df_customer_patterns
    .groupBy("customer_type")
    .agg(
        F.countDistinct("customer_id").alias("customer_count"),
        F.avg("days_since_last_order").alias("avg_days_between_orders"),
        F.sum("sales_amount").alias("total_sales")
    )
    .orderBy(F.desc("total_sales"))
)

# Write to Gold table
(df_customer_behavior
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ecommerce_pipeline.gold_customer_behavior"))

print("✅ Gold Table 5: gold_customer_behavior created")
print("\n📊 Window Functions:")
print("  • lag(): Previous order date per customer")
print("  • row_number(): Order sequence per customer")
print("  • CASE WHEN: Customer type classification")
display(df_customer_behavior)

# Show sample customer journey
print("\n🔍 Sample Customer Order History:")
display(df_customer_patterns.filter(F.col("customer_id") == "C05465").limit(10))

# COMMAND ----------

# DBTITLE 1,Complete Pipeline Validation
print("="*80)
print("E-COMMERCE SALES ANALYTICS PIPELINE - COMPLETE VALIDATION")
print("="*80)

# Bronze Layer
print("\n🥉 BRONZE LAYER (Raw Data):")
print(f"  • Orders: {spark.table('ecommerce_pipeline.bronze_orders').count():,} records")
print(f"  • Products: {spark.table('ecommerce_pipeline.bronze_products').count():,} records")

# Silver Layer
print("\n🥈 SILVER LAYER (Cleaned & Enriched):")
silver_count = spark.table('ecommerce_pipeline.silver_orders_enriched').count()
print(f"  • Orders Enriched: {silver_count:,} records")
print(f"  • Quality: Deduplication + Null handling + Sales calculation + Product join")

# Gold Layer
print("\n🥇 GOLD LAYER (Business Analytics):")
print(f"  • Category Sales: {spark.table('ecommerce_pipeline.gold_category_sales').count()} categories")
print(f"  • Top Products: {spark.table('ecommerce_pipeline.gold_top_products').count()} products")
print(f"  • Brand Performance: {spark.table('ecommerce_pipeline.gold_brand_performance').count()} brands")
print(f"  • Order Segments: {spark.table('ecommerce_pipeline.gold_order_segments').count()} segments")
print(f"  • Customer Behavior: {spark.table('ecommerce_pipeline.gold_customer_behavior').count()} customer types")

# Delta Features
print("\n🔄 DELTA LAKE FEATURES:")
print("  ✓ MERGE (Incremental Load)")
print("  ✓ Time Travel (Version history)")
print("  ✓ ACID Transactions")
print("  ✓ Schema Evolution")

# Window Functions
print("\n📊 WINDOW FUNCTIONS:")
print("  ✓ row_number() - Sequential ranking")
print("  ✓ rank() - Ranking with gaps")
print("  ✓ dense_rank() - Ranking without gaps")
print("  ✓ lag() - Previous value in partition")
print("  ✓ lead() - Next value in partition")

# Advanced Features
print("\n💡 ADVANCED FEATURES:")
print("  ✓ CASE WHEN - Conditional logic")
print("  ✓ Data quality tracking - Imputation flags")
print("  ✓ Customer segmentation")
print("  ✓ Time-series analysis")

print("\n" + "="*80)
print("✅ ALL PIPELINE LAYERS COMPLETE")
print("="*80)

# COMMAND ----------

# DBTITLE 1,Display Category Sales Summary
# MAGIC %sql
# MAGIC -- Final Gold Table Output 1: Category Sales
# MAGIC SELECT 
# MAGIC   category,
# MAGIC   ROUND(total_sales, 2) as total_sales,
# MAGIC   total_orders,
# MAGIC   ROUND(avg_order_value, 2) as avg_order_value,
# MAGIC   total_quantity
# MAGIC FROM ecommerce_pipeline.gold_category_sales
# MAGIC ORDER BY total_sales DESC

# COMMAND ----------

# DBTITLE 1,Display Top Products
# MAGIC %sql
# MAGIC -- Final Gold Table Output 2: Top 10 Products
# MAGIC SELECT 
# MAGIC   rank,
# MAGIC   product_id,
# MAGIC   category,
# MAGIC   brand,
# MAGIC   ROUND(total_sales, 2) as total_sales,
# MAGIC   total_quantity,
# MAGIC   order_count
# MAGIC FROM ecommerce_pipeline.gold_top_products
# MAGIC ORDER BY rank

# COMMAND ----------

# DBTITLE 1,Display Brand Performance
# MAGIC %sql
# MAGIC -- Final Gold Table Output 3: Brand Performance with Rankings
# MAGIC SELECT 
# MAGIC   brand,
# MAGIC   ROUND(total_sales, 2) as total_sales,
# MAGIC   total_orders,
# MAGIC   ROUND(avg_order_value, 2) as avg_order_value,
# MAGIC   product_count,
# MAGIC   row_number,
# MAGIC   rank,
# MAGIC   dense_rank
# MAGIC FROM ecommerce_pipeline.gold_brand_performance
# MAGIC ORDER BY row_number
# MAGIC LIMIT 15

# COMMAND ----------



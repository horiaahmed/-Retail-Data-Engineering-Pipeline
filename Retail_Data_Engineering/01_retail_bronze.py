# Databricks notebook source
# MAGIC %md
# MAGIC ### Customer Profiling

# COMMAND ----------

customers_df = spark.table("workspace.retail.customers")

display(customers_df)

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

print("Total records:", customers_df.count())

# COMMAND ----------

from pyspark.sql.functions import col

exact_duplicates = (
    customers_df
    .groupBy(*customers_df.columns)
    .count()
    .filter(col("count") > 1)
)

display(exact_duplicates)

print("Exact duplicate groups:", exact_duplicates.count())

# COMMAND ----------

from pyspark.sql.functions import countDistinct, col

different_records = (
    customers_df
    .groupBy("customer_id")
    .agg(countDistinct(
        "customer_name",
        "email",
        "city",
        "signup_date",
        "customer_segment"
    ).alias("different_versions"))
    .filter(col("different_versions") > 1)
)

display(different_records)

print("IDs with different records:", different_records.count())

# COMMAND ----------

print("Duplicate IDs:", duplicate_customer_ids.count())

# COMMAND ----------

duplicate_customer_ids = (
    customers_df
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
)

display(duplicate_customer_ids)

print("Duplicate customer IDs:", duplicate_customer_ids.count())

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, expr
bronze_customers_df = (
    customers_df
    .withColumn("source_table", lit("workspace.retail.customers"))
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("batch_id", expr("uuid()"))
)

display(bronze_customers_df)

# COMMAND ----------

print("Source records:", customers_df.count())
print("Bronze records:", bronze_customers_df.count())

print("Source columns:", len(customers_df.columns))
print("Bronze columns:", len(bronze_customers_df.columns))

# COMMAND ----------

bronze_customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.bronze_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Orders
# MAGIC

# COMMAND ----------

orders_df = spark.table("workspace.retail.orders")

display(orders_df.limit(10))

orders_df.printSchema()

print("Total records:", orders_df.count())

# COMMAND ----------

display(
    orders_df
    .groupBy("status")
    .count()
    .orderBy("count", ascending=False)
)

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

null_counts = orders_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in orders_df.columns
])

display(null_counts)

# COMMAND ----------

from pyspark.sql.functions import try_to_date, col

invalid_dates = orders_df.filter(
    try_to_date(col("order_date"), "yyyy-MM-dd").isNull()
)

display(invalid_dates.select("order_id", "order_date"))

print("Invalid dates:", invalid_dates.count())

# COMMAND ----------

from pyspark.sql.functions import col

negative_amounts = orders_df.filter(
    col("order_amount") < 0
)

display(
    negative_amounts
    .groupBy("status")
    .count()
    .orderBy("status")
)

# COMMAND ----------

display(
    negative_amounts
    .filter(col("status") != "Refunded")
    .select(
        "order_id",
        "customer_id",
        "order_amount",
        "status",
        "payment_method"
    )
)

# COMMAND ----------

from pyspark.sql.functions import col

customers_ids = customers_df.select("customer_id").distinct()

orphan_orders = orders_df.join(
    customers_ids,
    on="customer_id",
    how="left_anti"
)

print("Orders with missing customers:", orphan_orders.count())

display(orphan_orders.limit(10))

# COMMAND ----------

from pyspark.sql.functions import col

duplicate_orders = (
    orders_df
    .groupBy("order_id")
    .count()
    .filter(col("count") > 1)
)

display(duplicate_orders)

print("Duplicate order IDs:", duplicate_orders.count())

# COMMAND ----------

exact_duplicate_orders = (
    orders_df
    .groupBy(*orders_df.columns)
    .count()
    .filter(col("count") > 1)
)

display(exact_duplicate_orders)

print("Exact duplicate groups:", exact_duplicate_orders.count())

# COMMAND ----------

from pyspark.sql.functions import col, trim

invalid_order_ids = orders_df.filter(
    col("order_id").isNull() |
    (trim(col("order_id")) == "")
)

print("Invalid Order IDs:", invalid_order_ids.count())

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, expr

bronze_orders_df = (
    orders_df
    .withColumn("source_table", lit("workspace.retail.orders"))
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("batch_id", expr("uuid()"))
)

# COMMAND ----------

print("Source:", orders_df.count())
print("Bronze:", bronze_orders_df.count())

# COMMAND ----------

bronze_orders_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.bronze_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.retail.bronze_orders

# COMMAND ----------

# MAGIC %md
# MAGIC ### products

# COMMAND ----------

products_df = spark.table("workspace.retail.products")

display(products_df.limit(10))

products_df.printSchema()

print("Total records:", products_df.count())

# COMMAND ----------

from pyspark.sql.functions import col

duplicate_products = (
    products_df
    .groupBy("product_id")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate product IDs:", duplicate_products.count())

display(duplicate_products.orderBy(col("count").desc()))

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

display(
    products_df.select([
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in products_df.columns
    ])
)

# COMMAND ----------

from pyspark.sql.functions import col

invalid_prices = products_df.filter(
    col("unit_price") <= 0
)

display(invalid_prices)

print("Invalid prices:", invalid_prices.count())

# COMMAND ----------

display(
    products_df
    .groupBy("category", "active")
    .count()
    .orderBy("category", "active")
)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, expr

bronze_products_df = (
    products_df
    .withColumn("source_table", lit("workspace.retail.products"))
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("batch_id", expr("uuid()"))
)

# COMMAND ----------

bronze_products_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.bronze_products")

# COMMAND ----------

# MAGIC %md
# MAGIC ### orders

# COMMAND ----------

order_items_df = spark.table("workspace.retail.order_items")

display(order_items_df.limit(10))

order_items_df.printSchema()

print("Total records:", order_items_df.count())

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

display(
    order_items_df.select([
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in order_items_df.columns
    ])
)

# COMMAND ----------

duplicate_items = (
    order_items_df
    .groupBy("order_item_id")
    .count()
    .filter(col("count") > 1)
)

display(duplicate_items)

print("Duplicate item IDs:", duplicate_items.count())

# COMMAND ----------

exact_duplicate_items = (
    order_items_df
    .groupBy(*order_items_df.columns)
    .count()
    .filter(col("count") > 1)
)

display(exact_duplicate_items)

print("Exact duplicate groups:", exact_duplicate_items.count())

# COMMAND ----------

from pyspark.sql.functions import col

invalid_items = order_items_df.filter(
    (col("quantity") <= 0) |
    (col("unit_price") <= 0) |
    (col("discount_pct") < 0) |
    (col("discount_pct") > 1) |
    (col("line_total") < 0)
)

display(invalid_items)

print("Invalid item records:", invalid_items.count())

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

invalid_conditions = order_items_df.select(
    sum(when(col("quantity") <= 0, 1).otherwise(0)).alias("invalid_quantity"),
    sum(when(col("unit_price") <= 0, 1).otherwise(0)).alias("invalid_unit_price"),
    sum(when(
        (col("discount_pct") < 0) | (col("discount_pct") > 1),
        1
    ).otherwise(0)).alias("invalid_discount"),
    sum(when(col("line_total") < 0, 1).otherwise(0)).alias("negative_line_total")
)

display(invalid_conditions)

# COMMAND ----------

orders_ids = orders_df.select("order_id").distinct()

orphan_items_orders = order_items_df.join(
    orders_ids,
    on="order_id",
    how="left_anti"
)

print("Items with missing orders:", orphan_items_orders.count())

# COMMAND ----------

products_ids = products_df.select("product_id").distinct()

orphan_items_products = order_items_df.join(
    products_ids,
    on="product_id",
    how="left_anti"
)

print("Items with missing products:", orphan_items_products.count())

display(orphan_items_products.limit(10))

# COMMAND ----------

from pyspark.sql.functions import col, abs

calculated_items = order_items_df.withColumn(
    "expected_line_total",
    col("quantity") * col("unit_price") * (1 - col("discount_pct"))
)

mismatched_items = calculated_items.filter(
    abs(col("line_total") - col("expected_line_total")) > 0.01
)

print("Mismatched line totals:", mismatched_items.count())

display(mismatched_items.limit(10))

# COMMAND ----------

display(
    mismatched_items.select(
        "order_item_id",
        "quantity",
        "unit_price",
        "discount_pct",
        "line_total",
        "expected_line_total"
    )
)

# COMMAND ----------

invalid_quantity_df = order_items_df.filter(
    col("quantity") <= 0
)

missing_products_df = order_items_df.join(
    products_df.select("product_id"),
    on="product_id",
    how="left_anti"
)

overlap_df = invalid_quantity_df.join(
    missing_products_df.select("order_item_id"),
    on="order_item_id",
    how="inner"
)

print("Invalid quantity:", invalid_quantity_df.count())
print("Missing products:", missing_products_df.count())
print("Both conditions:", overlap_df.count())

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, expr

bronze_order_items_df = (
    order_items_df
    .withColumn("source_table", lit("workspace.retail.order_items"))
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("batch_id", expr("uuid()"))
)

print("Source count:", order_items_df.count())
print("Bronze DataFrame count:", bronze_order_items_df.count())

# COMMAND ----------

bronze_order_items_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.bronze_order_items")
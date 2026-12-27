# Databricks notebook source
from pyspark.sql.functions import col, sum, when

bronze_customers_df = spark.table(
    "workspace.retail.bronze_customers"
)

null_counts = bronze_customers_df.select([
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in bronze_customers_df.columns
])

display(null_counts)

# COMMAND ----------

from pyspark.sql.functions import col

invalid_emails_df = bronze_customers_df.filter(
    col("email").isNull() |
    (col("email") == "") |
    (~col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"))
)

print("Invalid emails:", invalid_emails_df.count())

display(invalid_emails_df.limit(10))

# COMMAND ----------

source_columns = [
    "customer_id",
    "customer_name",
    "email",
    "city",
    "signup_date",
    "customer_segment"
]

silver_customers_df = bronze_customers_df.dropDuplicates(source_columns)

print("Bronze count:", bronze_customers_df.count())
print("Silver candidate count:", silver_customers_df.count())

# COMMAND ----------

silver_customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.silver_customers")

# COMMAND ----------

# MAGIC %md orders
# MAGIC Issue	Records
# MAGIC Exact duplicates	100
# MAGIC Invalid dates	45
# MAGIC Missing order amounts	120
# MAGIC Negative amounts غير مبررة	25
# MAGIC Missing customer references	40

# COMMAND ----------

from pyspark.sql.functions import col, try_to_date

bronze_orders_df = spark.table(
    "workspace.retail.bronze_orders"
)

orders_prepared_df = bronze_orders_df.withColumn(
    "order_date_parsed",
    try_to_date(col("order_date"), "yyyy-MM-dd")
)

print("Bronze records:", bronze_orders_df.count())

display(
    orders_prepared_df.select(
        "order_id",
        "order_date",
        "order_date_parsed",
        "status",
        "order_amount"
    ).limit(10)
)

# COMMAND ----------

invalid_dates_df = orders_prepared_df.filter(
    col("order_date_parsed").isNull()
)

print("Invalid dates:", invalid_dates_df.count())

display(
    invalid_dates_df.select(
        "order_id",
        "order_date",
        "order_date_parsed"
    ).limit(10)
)

# COMMAND ----------

missing_amount_df = orders_prepared_df.filter(
    col("order_amount").isNull()
)

print("Missing order amounts:", missing_amount_df.count())

display(
    missing_amount_df.select(
        "order_id",
        "customer_id",
        "order_amount",
        "status"
    ).limit(10)
)

# COMMAND ----------

negative_orders_df = orders_prepared_df.filter(
    col("order_amount") < 0
)

display(
    negative_orders_df.groupBy("status").count()
)

# COMMAND ----------

missing_customer_df = orders_prepared_df.join(
    spark.table("workspace.retail.silver_customers")
        .select("customer_id"),
    on="customer_id",
    how="left_anti"
)

print("Orders with missing customer references:", missing_customer_df.count())

display(
    missing_customer_df.select(
        "order_id",
        "customer_id",
        "status",
        "order_amount"
    ).limit(10)
)

# COMMAND ----------

order_source_columns = [
    "order_id",
    "customer_id",
    "order_date",
    "order_amount",
    "status",
    "payment_method",
    "sales_channel"
]

orders_without_metadata = bronze_orders_df.select(
    *order_source_columns
)

print(
    "Bronze source rows:",
    orders_without_metadata.count()
)

print(
    "After exact deduplication:",
    orders_without_metadata.dropDuplicates().count()
)

# COMMAND ----------

orders_dedup_df = orders_prepared_df.dropDuplicates(
    order_source_columns
)

print("Before deduplication:", orders_prepared_df.count())
print("After deduplication:", orders_dedup_df.count())

# COMMAND ----------

from pyspark.sql.functions import (
    col, when, array, lit, expr, size
)

orders_flagged_df = orders_dedup_df.withColumn(
    "quarantine_reasons",
    array(
        when(
            col("order_date_parsed").isNull(),
            lit("invalid_order_date")
        ),
        when(
            col("order_amount").isNull(),
            lit("missing_order_amount")
        ),
        when(
            (col("order_amount") < 0) &
            (col("status") != "Refunded"),
            lit("unexplained_negative_amount")
        ),
        when(
            col("customer_id").isNull(),
            lit("missing_customer_id")
        )
    )
)

# COMMAND ----------

display(
    orders_flagged_df.select(
        "order_id",
        "quarantine_reasons"
    ).filter(
        size(col("quarantine_reasons")) > 0
    ).limit(10)
)

# COMMAND ----------

orders_flagged_df = orders_flagged_df.withColumn(
    "quarantine_reasons",
    expr("filter(quarantine_reasons, x -> x IS NOT NULL)")
)

# COMMAND ----------

display(
    orders_flagged_df.select(
        "order_id",
        "quarantine_reasons"
    ).filter(
        size(col("quarantine_reasons")) > 0
    ).limit(10)
)

# COMMAND ----------

silver_customer_ids = (
    spark.table("workspace.retail.silver_customers")
    .select("customer_id")
)

orders_flagged_df = orders_flagged_df.join(
    silver_customer_ids.withColumn("customer_exists", lit(True)),
    on="customer_id",
    how="left"
).withColumn(
    "quarantine_reasons",
    when(
        col("customer_exists").isNull(),
        expr("concat(quarantine_reasons, array('customer_not_found'))")
    ).otherwise(col("quarantine_reasons"))
).drop("customer_exists")

# COMMAND ----------

display(
    orders_flagged_df.filter(
        expr("array_contains(quarantine_reasons, 'customer_not_found')")
    ).select(
        "order_id",
        "customer_id",
        "quarantine_reasons"
    ).limit(10)
)

# COMMAND ----------

from pyspark.sql.functions import explode

reason_counts_df = (
    orders_flagged_df
    .select(explode(col("quarantine_reasons")).alias("reason"))
    .groupBy("reason")
    .count()
    .orderBy("reason")
)

display(reason_counts_df)

# COMMAND ----------

quarantined_orders_df = orders_flagged_df.filter(
    size(col("quarantine_reasons")) > 0
)

valid_orders_df = orders_flagged_df.filter(
    size(col("quarantine_reasons")) == 0
)

print("Deduplicated orders:", orders_flagged_df.count())
print("Unique quarantined orders:", quarantined_orders_df.count())
print("Valid orders:", valid_orders_df.count())

print(
    "Reconciliation:",
    quarantined_orders_df.count() + valid_orders_df.count()
)

# COMMAND ----------

quarantine_orders_final_df = quarantined_orders_df.drop(
    "order_date_parsed"
)

quarantine_orders_final_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.quarantine_orders")

# COMMAND ----------

spark.table(
    "workspace.retail.quarantine_orders"
).count()

# COMMAND ----------

silver_orders_df = (
    valid_orders_df
    .drop("order_date_parsed")
    .withColumn(
        "order_date",
        try_to_date(col("order_date"), "yyyy-MM-dd")
    )
)

silver_orders_df.printSchema()

# COMMAND ----------

silver_orders_df = silver_orders_df.drop("quarantine_reasons")

silver_orders_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.silver_orders")

# COMMAND ----------

saved_orders_df = spark.table("workspace.retail.silver_orders")

print("Silver Orders count:", saved_orders_df.count())

saved_orders_df.printSchema()

# COMMAND ----------

bronze_products_df = spark.table(
    "workspace.retail.bronze_products"
)

print("Total products:", bronze_products_df.count())

display(
    bronze_products_df.groupBy("active").count()
)

# COMMAND ----------

product_source_columns = [
    "product_id",
    "product_name",
    "category",
    "unit_price",
    "active"
]

silver_products_df = bronze_products_df.dropDuplicates(
    product_source_columns
)

print("Bronze count:", bronze_products_df.count())
print("Silver candidate count:", silver_products_df.count())

# COMMAND ----------

silver_products_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.silver_products")

# COMMAND ----------

bronze_order_items_df = spark.table(
    "workspace.retail.bronze_order_items"
)

print("Bronze Order Items:", bronze_order_items_df.count())

display(
    bronze_order_items_df.select(
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount_pct",
        "line_total"
    ).limit(10)
)

# COMMAND ----------

item_source_columns = [
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "discount_pct",
    "line_total"
]

order_items_dedup_df = bronze_order_items_df.dropDuplicates(
    item_source_columns
)

print("Bronze count:", bronze_order_items_df.count())
print("After deduplication:", order_items_dedup_df.count())

# COMMAND ----------

invalid_quantity_df = order_items_dedup_df.filter(
    col("quantity") <= 0
)

print("Invalid quantities:", invalid_quantity_df.count())

display(
    invalid_quantity_df.select(
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_total"
    ).limit(10)
)

# COMMAND ----------

silver_product_ids = spark.table(
    "workspace.retail.silver_products"
).select("product_id")

missing_products_df = order_items_dedup_df.join(
    silver_product_ids,
    on="product_id",
    how="left_anti"
)

print("Missing product references:", missing_products_df.count())

display(
    missing_products_df.select(
        "order_item_id",
        "order_id",
        "product_id",
        "quantity"
    ).limit(10)
)

# COMMAND ----------

silver_order_ids = spark.table(
    "workspace.retail.silver_orders"
).select("order_id")

missing_orders_df = order_items_dedup_df.join(
    silver_order_ids,
    on="order_id",
    how="left_anti"
)

print("Missing order references:", missing_orders_df.count())

display(
    missing_orders_df.select(
        "order_item_id",
        "order_id",
        "product_id",
        "quantity"
    ).limit(10)
)

# COMMAND ----------

bronze_order_ids = spark.table(
    "workspace.retail.bronze_orders"
).select("order_id")

missing_from_bronze_df = order_items_dedup_df.join(
    bronze_order_ids,
    on="order_id",
    how="left_anti"
)

print(
    "Items with orders missing from Bronze:",
    missing_from_bronze_df.count()
)

# COMMAND ----------

print(
    "Invalid quantity AND missing product:",
    invalid_quantity_df.join(
        missing_products_df,
        on="order_item_id",
        how="inner"
    ).count()
)

print(
    "Invalid quantity AND missing order:",
    invalid_quantity_df.join(
        missing_orders_df,
        on="order_item_id",
        how="inner"
    ).count()
)

print(
    "Missing product AND missing order:",
    missing_products_df.join(
        missing_orders_df,
        on="order_item_id",
        how="inner"
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import col, when, array, expr, lit

# IDs of valid products and orders in Silver
valid_product_ids = (
    spark.table("workspace.retail.silver_products")
    .select("product_id")
    .withColumn("product_exists", lit(True))
)

valid_order_ids = (
    spark.table("workspace.retail.silver_orders")
    .select("order_id")
    .withColumn("order_exists", lit(True))
)

# Add existence flags
items_checked_df = (
    order_items_dedup_df
    .join(valid_product_ids, on="product_id", how="left")
    .join(valid_order_ids, on="order_id", how="left")
)

# Assign quarantine reasons
items_flagged_df = items_checked_df.withColumn(
    "quarantine_reasons",
    array(
        when(col("quantity") <= 0, "invalid_quantity"),
        when(col("product_exists").isNull(), "product_not_found"),
        when(col("order_exists").isNull(), "parent_order_not_in_silver")
    )
)

# Remove empty reasons
items_flagged_df = items_flagged_df.withColumn(
    "quarantine_reasons",
    expr("filter(quarantine_reasons, x -> x IS NOT NULL)")
)

# COMMAND ----------

from pyspark.sql.functions import size

quarantine_items_df = items_flagged_df.filter(
    size(col("quarantine_reasons")) > 0
)

valid_items_df = items_flagged_df.filter(
    size(col("quarantine_reasons")) == 0
)

print("Quarantine:", quarantine_items_df.count())
print("Valid:", valid_items_df.count())

# COMMAND ----------

from pyspark.sql.functions import explode

quarantine_items_df \
    .select(explode("quarantine_reasons").alias("reason")) \
    .groupBy("reason") \
    .count() \
    .show()

# COMMAND ----------

quarantine_items_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.quarantine_order_items")

# COMMAND ----------

spark.table("workspace.retail.quarantine_order_items").count()

# COMMAND ----------

silver_order_items_df = (
    valid_items_df
    .drop(
        "product_exists",
        "order_exists",
        "quarantine_reasons"
    )
)

# COMMAND ----------

silver_order_items_df.printSchema()

print("Silver Order Items:", silver_order_items_df.count())

# COMMAND ----------

silver_order_items_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.silver_order_items")

# COMMAND ----------

print(
    spark.table("workspace.retail.silver_order_items").count()
)

# COMMAND ----------

silver_items = spark.table("workspace.retail.silver_order_items")
silver_orders = spark.table("workspace.retail.silver_orders")
silver_products = spark.table("workspace.retail.silver_products")

missing_orders = silver_items.join(
    silver_orders.select("order_id"),
    on="order_id",
    how="left_anti"
)

missing_products = silver_items.join(
    silver_products.select("product_id"),
    on="product_id",
    how="left_anti"
)

print("Items with missing orders:", missing_orders.count())
print("Items with missing products:", missing_products.count())
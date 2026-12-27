# Databricks notebook source
from pyspark.sql.functions import col, sum, count

completed_orders = (
    spark.table("workspace.retail.silver_orders")
    .filter(col("status") == "Completed")
    .select("order_id", "order_amount")
)

items_totals = (
    spark.table("workspace.retail.silver_order_items")
    .groupBy("order_id")
    .agg(
        sum("line_total").alias("items_total"),
        count("*").alias("item_count")
    )
)

reconciliation_df = (
    completed_orders
    .join(items_totals, on="order_id", how="left")
    .withColumn(
        "difference",
        col("order_amount") - col("items_total")
    )
)

# COMMAND ----------

from pyspark.sql.functions import col, abs as spark_abs

mismatched_orders = reconciliation_df.filter(
    (col("difference").isNotNull()) &
    (spark_abs(col("difference")) > 0.01)
)

print("Orders with amount mismatch:", mismatched_orders.count())

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    countDistinct,
    sum,
    avg,
    round
)

silver_orders_df = spark.table(
    "workspace.retail.silver_orders"
)

completed_orders_df = silver_orders_df.filter(
    col("status") == "Completed"
)

# COMMAND ----------

gold_daily_sales_df = (
    completed_orders_df
    .groupBy("order_date")
    .agg(
        countDistinct("order_id").alias("completed_orders"),

        round(
            sum("order_amount"), 2
        ).alias("net_sales"),

        round(
            avg("order_amount"), 2
        ).alias("average_order_value")
    )
    .orderBy("order_date")
)

# COMMAND ----------

gold_daily_sales_df.show(10, truncate=False)

print("Gold Daily Sales Rows:", gold_daily_sales_df.count())

gold_daily_sales_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum, count

print(
    "Duplicate dates:",
    gold_daily_sales_df.groupBy("order_date")
    .count()
    .filter(col("count") > 1)
    .count()
)

print(
    "Invalid sales rows:",
    gold_daily_sales_df.filter(
        col("net_sales").isNull() | (col("net_sales") < 0)
    ).count()
)

print(
    "Gold total orders:",
    gold_daily_sales_df.agg(
        sum("completed_orders")
    ).first()[0]
)

# COMMAND ----------

gold_daily_sales_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.gold_daily_sales")

# COMMAND ----------

spark.table(
    "workspace.retail.gold_daily_sales"
).count()

# COMMAND ----------

from pyspark.sql.functions import col

silver_items_df = spark.table(
    "workspace.retail.silver_order_items"
)

completed_order_ids = (
    spark.table("workspace.retail.silver_orders")
    .filter(col("status") == "Completed")
    .select("order_id")
)

completed_items_df = silver_items_df.join(
    completed_order_ids,
    on="order_id",
    how="inner"
)

print("Completed Order Items:", completed_items_df.count())

# COMMAND ----------

silver_products_df = spark.table(
    "workspace.retail.silver_products"
)

product_items_df = completed_items_df.join(
    silver_products_df.select(
        "product_id",
        "product_name",
        "category",
        "active"
    ),
    on="product_id",
    how="inner"
)

print("Product Items:", product_items_df.count())

product_items_df.select(
    "product_id",
    "product_name",
    "category",
    "quantity",
    "line_total"
).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    count,
    countDistinct,
    sum,
    round
)

product_metrics_df = (
    product_items_df
    .groupBy(
        "product_id",
        "product_name",
        "category",
        "active"
    )
    .agg(
        count("order_item_id").alias("total_order_items"),
        countDistinct("order_id").alias("total_orders"),
        sum("quantity").alias("units_sold"),
        round(sum("line_total"), 2).alias("total_revenue")
    )
)

print("Products with Sales:", product_metrics_df.count())

product_metrics_df.orderBy(
    "total_revenue",
    ascending=False
).show(10, truncate=False)


# COMMAND ----------

from pyspark.sql.functions import col, sum, when

product_metrics_df.select(
    sum(when(col("total_revenue") == 0, 1).otherwise(0))
    .alias("products_with_zero_revenue"),

    sum(when(col("active") == False, 1).otherwise(0))
    .alias("inactive_products")
).show()

# COMMAND ----------

from pyspark.sql.functions import col, count

# Check duplicate products
product_metrics_df.groupBy("product_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# Check NULL values
product_metrics_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in [
        "product_id",
        "product_name",
        "category",
        "total_order_items",
        "total_orders",
        "units_sold",
        "total_revenue"
    ]
]).show()

# Check negative metrics
product_metrics_df.filter(
    (col("units_sold") < 0) |
    (col("total_revenue") < 0)
).count()

# COMMAND ----------

product_metrics_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.retail.gold_product_performance")

# COMMAND ----------

spark.table(
    "workspace.retail.gold_product_performance"
).count()

# COMMAND ----------

from pyspark.sql.functions import col

silver_customers_df = spark.table(
    "workspace.retail.silver_customers"
)

completed_customer_orders_df = (
    spark.table("workspace.retail.silver_orders")
    .filter(col("status") == "Completed")
    .join(
        silver_customers_df,
        on="customer_id",
        how="inner"
    )
)

print(
    "Completed Customer Orders:",
    completed_customer_orders_df.count()
)

completed_customer_orders_df.select(
    "customer_id",
    "customer_name",
    "order_id",
    "order_date",
    "order_amount"
).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    countDistinct,
    sum,
    avg,
    min,
    max,
    round
)

customer_metrics_df = (
    completed_customer_orders_df
    .groupBy(
        "customer_id",
        "customer_name",
        "email",
        "city",
        "customer_segment"
    )
    .agg(
        countDistinct("order_id").alias("total_orders"),
        round(sum("order_amount"), 2).alias("total_spent"),
        round(avg("order_amount"), 2).alias("average_order_value"),
        min("order_date").alias("first_order_date"),
        max("order_date").alias("last_order_date")
    )
)

print("Customers with Completed Orders:", customer_metrics_df.count())

customer_metrics_df.orderBy(
    "total_spent",
    ascending=False
).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, coalesce, lit

gold_customer_performance_df = (
    silver_customers_df
    .join(
        customer_metrics_df,
        on=[
            "customer_id",
            "customer_name",
            "email",
            "city",
            "customer_segment"
        ],
        how="left"
    )
    .withColumn(
        "total_orders",
        coalesce(col("total_orders"), lit(0))
    )
    .withColumn(
        "total_spent",
        coalesce(col("total_spent"), lit(0.0))
    )
)

print("Gold Customers:", gold_customer_performance_df.count())

gold_customer_performance_df.filter(
    col("total_orders") == 0
).show(truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, count, when

# 1. Total customers
print("Total Customers:", gold_customer_performance_df.count())

# 2. Duplicate customer IDs
gold_customer_performance_df.groupBy("customer_id") \
    .count() \
    .filter(col("count") > 1) \
    .show()

# 3. NULL checks
gold_customer_performance_df.select(
    count(when(col("total_orders").isNull(), 1)).alias("null_orders"),
    count(when(col("total_spent").isNull(), 1)).alias("null_spent")
).show()

# 4. Customers with zero orders
gold_customer_performance_df.filter(
    col("total_orders") == 0
).select(
    "customer_id",
    "total_orders",
    "total_spent",
    "average_order_value",
    "first_order_date",
    "last_order_date"
).show(truncate=False)

# COMMAND ----------

gold_customer_performance_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.retail.gold_customer_performance"
    )
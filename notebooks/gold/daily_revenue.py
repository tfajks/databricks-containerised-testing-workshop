# Databricks notebook source
# MAGIC %md
# MAGIC # Daily Revenue
# MAGIC This notebook builds the daily revenue gold table by aggregating customer orders from the `silver.customer_orders` table. The resulting gold table summarizes total revenue per day and country.
# MAGIC

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main processing function
# MAGIC We define an encapsulating processing function, with dependency injection. This is where all the data ingestion/transformation logic resides. We can then import this processing function into our unit test framework for integration testing as needed.
# MAGIC
# MAGIC
# MAGIC #### Order Validation & Cleanup
# MAGIC The following steps are performed in the processing stage below:
# MAGIC
# MAGIC - Retrieve the most recent `_processed_timestamp` from the `gold.daily_revenue` table to determine the cutoff for previously ingested data.
# MAGIC - Incrementally load new customer orders from the `silver.customer_orders` table where the order timestamp is greater than the last processed timestamp.
# MAGIC - Aggregate the new orders by `event_date` and `country` to compute daily revenue.
# MAGIC - Add a new `_processed_timestamp` column to record the processing time for each aggregated record.
# MAGIC - Insert the resulting records into the `gold.daily_revenue` table.

# COMMAND ----------

from libs.io.delta import delta_table_atomic_upsert
from libs import helpers
from libs import aggregations
from libs.gold.update_table import update_gold_revenue_table
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

def compute_new_daily_revenue(
    spark: SparkSession,
    target_table: str,
    source_table: str
):
    gold_last_processed_time = helpers.get_max_processed_time(spark, target_table)

    customer_orders_silver = spark.table(source_table)
    customer_orders_silver = helpers.filter_from_timestamp(customer_orders_silver, gold_last_processed_time, timestamp_column="order_ts")

    # Aggregate daily revenue with processing timestamp
    daily_revenue_new = aggregations.compute_daily_revenue_from_customer_orders(customer_orders_silver)
    daily_revenue_new = helpers.add_static_processing_time(daily_revenue_new)

    # Merge into existing gold table (upsert pattern)
    update_gold_revenue_table(spark, target_table, daily_revenue_new)


# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook invocation
# MAGIC We invoke our process if this is run as a task / job.

# COMMAND ----------

if __name__ == "__main__":
    CATALOG_NAME = "workshop_databricks_workspace"
    SCHEMA_NAME = "gold"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

    target_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.daily_revenue"
    source_table = f"{CATALOG_NAME}.silver.customer_orders"

    compute_new_daily_revenue(spark, target_table, source_table)


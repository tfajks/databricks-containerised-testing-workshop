# Databricks notebook source
# MAGIC %md
# MAGIC # Order and customer merging transformations
# MAGIC
# MAGIC This notebook retrieves validated orders and customers data from the silver layer, joins them, and performs join validation. Records passing validation are promoted to `silver.customer_orders_valid`, while invalid records are sent to `silver.customer_orders_invalid`.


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
# MAGIC - Retrieves the last timestamp from the `customer_orders_valid` table to determine the point for incremental loading.
# MAGIC - Loads only new orders from the validated `silver.orders` table based on this timestamp.
# MAGIC - Merges these new orders with the customers table.
# MAGIC - Adds a processing time column to the merged dataset for this run.
# MAGIC - Validates the merged data; valid records are promoted to `silver.customer_orders`, while invalid records are written to `silver.customer_orders_invalid`.

# COMMAND ----------

from libs import transformations
from libs import helpers
from pyspark.sql.functions import from_json, col, lit
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from libs.validations import validate_customer_orders
from pyspark.sql.functions import to_timestamp
from libs.io.delta import delta_table_atomic_upsert
from datetime import datetime
from pyspark.sql import SparkSession

def merge_customers_and_orders(
    spark: SparkSession,
    target_customer_orders_table: str,
    target_customer_orders_invalid_table: str,
    source_orders_table: str,
    source_customers_table: str
):
    silver_last_processed_time = helpers.get_max_processed_time(spark, target_customer_orders_table)

    # Only get incremental orders since last processing time
    orders_silver = spark.table(source_orders_table)
    orders_silver = helpers.filter_from_timestamp(orders_silver, silver_last_processed_time)

    # Get our customers and merge with the orders table
    customers = spark.table(source_customers_table)
    customer_orders = transformations.create_customer_orders_table(orders_silver, customers)

    # Add new _processing_time
    customer_orders = helpers.add_static_processing_time(customer_orders)

    # Validate merge
    valid_customer_orders, invalid_customer_orders = validate_customer_orders(customer_orders)

    delta_table_atomic_upsert(
        spark=spark,
        dataframe=valid_customer_orders,
        table_name=target_customer_orders_table,
        keys=["order_id"],
    )

    delta_table_atomic_upsert(
        spark=spark,
        dataframe=invalid_customer_orders,
        table_name=target_customer_orders_invalid_table,
        keys=["order_id"],
    )


# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook invocation
# MAGIC We invoke our process if this is run as a task / job.
# MAGIC

# COMMAND ----------

if __name__ == "__main__":
    CATALOG_NAME = "workshop_databricks_workspace"
    SCHEMA_NAME = "silver"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

    target_customer_orders_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.customer_orders"
    target_customer_orders_invalid_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.customer_orders_invalid"
    source_orders_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.orders"
    source_customers_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.customers"

    merge_customers_and_orders(
        spark=spark,
        target_customer_orders_table=target_customer_orders_table,
        target_customer_orders_invalid_table=target_customer_orders_invalid_table,
        source_orders_table=source_orders_table,
        source_customers_table=source_customers_table
    )

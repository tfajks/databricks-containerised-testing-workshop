# Databricks notebook source
# MAGIC %md
# MAGIC # Order Validation & Cleanup
# MAGIC
# MAGIC This notebook validates and deduplicates new order data using a set of validation rules and ingests valid orders into the silver `orders` table, and invalid customers to the `orders_invalid` table. This is an incremental process.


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
# MAGIC 1. Retrieve the latest ingestion timestamp from the `silver.orders` table to determine the cutoff for new data.
# MAGIC 2. Incrementally load new order data from the `bronze.orders` table, filtering for records with a `_processed_timestamp` greater than the last ingested timestamp.
# MAGIC 3. Parse the raw order data, which is stored as a JSON string in the `bronze.orders` table (ingested from EventHub).
# MAGIC 4. Add a static processing timestamp to each order to record when this notebook run processed the data.
# MAGIC 5. Apply a predefined set of validation rules to each order.
# MAGIC 6. Promote valid orders to the `silver.orders` table, and route invalid orders to the `silver.invalid_orders` table for further review.

# COMMAND ----------

from libs import transformations
from libs import helpers
from pyspark.sql.functions import from_json, col
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from libs.validations import validate_orders
from pyspark.sql.functions import to_timestamp
from libs.io.delta import delta_table_atomic_upsert
from pyspark.sql import SparkSession

def validate_orders_in_silver(
    spark: SparkSession,
    target_orders_table: str,
    target_invalid_orders_table: str,
    source_orders_table: str
):
    silver_last_processed_time = helpers.get_max_processed_time(spark, target_orders_table)

    # Only get incremental orders since last processing time
    orders_bronze_raw = spark.table(source_orders_table)
    orders_bronze_raw = helpers.filter_from_timestamp(orders_bronze_raw, silver_last_processed_time)

    # Parse the eventhub order data
    orders_parsed = transformations.parse_raw_orders(orders_bronze_raw)

    # Add new _processing_time
    orders_parsed = helpers.add_static_processing_time(orders_parsed)

    # Validate the order data
    valid_orders, invalid_orders = validate_orders(orders_parsed)

    # Deduplicate in batch
    orders_dedup = transformations.deduplicate_orders(valid_orders)

    # Insert cleaned and invalid orders
    delta_table_atomic_upsert(
        spark=spark,
        dataframe=orders_dedup,
        table_name=target_orders_table,
        keys=["order_id"],
    )

    delta_table_atomic_upsert(
        spark=spark,
        dataframe=invalid_orders,
        table_name=target_invalid_orders_table,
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

    target_orders_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.orders"
    target_invalid_orders_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.orders_invalid"
    source_orders_table = f"{CATALOG_NAME}.bronze.orders"

    validate_orders_in_silver(spark, target_orders_table, target_invalid_orders_table, source_orders_table)

# Databricks notebook source
# MAGIC %md
# MAGIC # Customer Validation & Cleanup
# MAGIC
# MAGIC This notebook validates and deduplicates new customer data using a set of validation rules and ingests valid customers into the silver `customers` table, and invalid customers to the `customers_invalid` table. This is an incremental process.


# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main processing function
# MAGIC We define an encapsulating processing function, with dependency injection. This is where all the data ingestion/transformation logic resides. We can then import this processing function into our unit test framework for integration testing as needed.
# MAGIC
# MAGIC
# MAGIC #### Customer Validation & Cleanup
# MAGIC The following steps are performed in the processing stage below:
# MAGIC
# MAGIC 1. Retrieve the last processed timestamp from the `silver.customers` table to determine the cutoff for incremental loading.
# MAGIC 2. Query the `bronze.customers` table for new customer records with a `_processed_timestamp` greater than the last processed timestamp.
# MAGIC 3. Assign a new processing timestamp to the current batch of data.
# MAGIC 4. Apply validation rules and deduplication logic to the new customer records.
# MAGIC 5. Insert valid, deduplicated customers into the `silver.customers` table.
# MAGIC 6. Insert invalid customers (those failing validation) into the `silver.customers_invalid` table for further review.

# COMMAND ----------

from libs import transformations
from pyspark.sql.functions import from_json, col
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from libs.validations import validate_customers
from libs.io.delta import delta_table_atomic_upsert
from libs import helpers
from pyspark.sql import SparkSession

def validate_customers_in_silver(
    spark: SparkSession,
    target_customers_table: str,
    target_customers_invalid_table: str,
    source_customers_table: str
):
    silver_last_processed_time = helpers.get_max_processed_time(spark, target_customers_table)

    # Only get incremental customers since last processing time
    customers_bronze_raw = spark.table(source_customers_table)
    customers_bronze_raw = helpers.filter_from_timestamp(customers_bronze_raw, silver_last_processed_time)
    print("BRONZE RAW TIME CUSTOMERS")
    print(customers_bronze_raw.collect())

    # Add new _processing_time
    customers_bronze_raw = helpers.add_static_processing_time(customers_bronze_raw)

    # Validation of raw data
    valid_customers, invalid_customers = validate_customers(customers_bronze_raw)
    print("VALID CUSTOMERS")
    print(valid_customers.collect())
    print("INVALID CUSTOMERS")
    print(valid_customers.collect())

    # Deduplicate in batch
    customers_dedup = transformations.deduplicate_customers(valid_customers)

    print("DEDUPLICATED CUSTOMERS")
    print(customers_dedup.collect())

    delta_table_atomic_upsert(
        spark=spark,
        dataframe=customers_dedup,
        table_name=target_customers_table,
        keys=["customer_id"],
    )

    delta_table_atomic_upsert(
        spark=spark,
        dataframe=invalid_customers,
        table_name=target_customers_invalid_table,
        keys=["customer_id"],
    )


# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook invocation
# MAGIC We invoke our process if this is run as a task / job.

# COMMAND ----------

if __name__ == "__main__":
    CATALOG_NAME = "workshop_databricks_workspace"
    SCHEMA_NAME = "silver"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

    target_customers_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.customers"
    target_customers_invalid_table = f"{CATALOG_NAME}.{SCHEMA_NAME}.customers_invalid"
    source_customers_table = f"{CATALOG_NAME}.bronze.customers"

    validate_customers_in_silver(
        spark=spark,
        target_customers_table=target_customers_table,
        target_customers_invalid_table=target_customers_invalid_table,
        source_customers_table=source_customers_table
    )

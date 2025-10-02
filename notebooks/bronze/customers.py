# Databricks notebook source
# MAGIC %md
# MAGIC # Customer Ingestion
# MAGIC
# MAGIC This notebook ingests customer data from a storage account using Databricks Auto Loader and saves the raw data to the bronze layer of the medallion architecture. Auto Loader enables scalable, incremental ingestion of new files as they arrive, ensuring that the bronze table contains the latest raw customer data for downstream processing

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main processing function
# MAGIC We define an encapsulating processing function, with dependency injection. This is where all the data ingestion/transformation logic resides. We can then import this processing function into our unit test framework for integration testing as needed.
# MAGIC
# MAGIC
# MAGIC #### Customer Ingestion Processing
# MAGIC The following steps are performed in the processing stage below:
# MAGIC
# MAGIC 1. **Initialize the Auto Loader stream:**  
# MAGIC    Databricks Auto Loader is configured to incrementally ingest new files as they arrive in the source storage location.
# MAGIC
# MAGIC 2. **Add a static processing time column:**  
# MAGIC    A column with the current processing timestamp is added to each ingested record to track when the data was processed.
# MAGIC
# MAGIC 3. **Write to the Delta table:**  
# MAGIC    The ingested and transformed data is written to the Delta table in the bronze layer, ensuring reliable storage and enabling downstream processing.

# COMMAND ----------

# Import dependencies
from libs.io.autoloader import create_autoloader_read_stream
from libs.io.write_stream import write_to_delta_table, OutputMode
from pyspark.sql.functions import current_timestamp
from datetime import datetime
from pyspark.sql.functions import lit
from libs import helpers
from pyspark.sql import SparkSession

def ingest_customers_to_bronze_layer(
        spark: SparkSession,
        table_path: str,
        data_folder: str,
        data_schema: str,
        data_checkpoint: str
    ):

    autoloader_stream = create_autoloader_read_stream(spark=spark, format="csv", schema_location=data_schema, data_location=data_folder)

    autoloader_stream = helpers.add_static_processing_time(autoloader_stream)

    write_stream = write_to_delta_table(df=autoloader_stream, checkpoint_path=data_checkpoint, table_path=table_path)

    write_stream.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook invocation
# MAGIC We invoke our process if this is run as a task / job.

# COMMAND ----------

if __name__ == "__main__":
    SOURCE_CONTAINER_NAME = "source"
    CHECKPOINTS_CONTAINER_NAME = "checkpoints"
    STORAGE_ACCOUNT = "dbtestingstorageaccount"

    # Sources and checkpointing paths
    source_path = f"abfss://{SOURCE_CONTAINER_NAME}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
    checkpoints_path = f"abfss://{CHECKPOINTS_CONTAINER_NAME}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
    data_folder = f"{source_path}/customers"
    data_schema = f"{checkpoints_path}/schema/customers"
    data_checkpoint = f"{checkpoints_path}/checkpoints/customers"

    # Table names
    CATALOG_NAME = "workshop_databricks_workspace"
    SCHEMA_NAME = "bronze"
    TABLE_NAME = "customers"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

    table_path = f"{CATALOG_NAME}.{SCHEMA_NAME}.{TABLE_NAME}"

    ingest_customers_to_bronze_layer(
        spark=spark,
        table_path=table_path,
        data_folder=data_folder,
        data_schema=data_schema,
        data_checkpoint=data_checkpoint
    )

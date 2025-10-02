# Databricks notebook source
# MAGIC %md
# MAGIC # Order Ingestion
# MAGIC
# MAGIC This notebook batch ingests order data from an eventhub instance using the kafka endpoint and saves the raw data to the bronze layer of the medallion architecture. 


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
# MAGIC - Initializes a Kafka streaming DataFrame to read order data from EventHub.
# MAGIC - Writes the ingested streaming data to a Delta table in the bronze layer.

# COMMAND ----------

from libs.io.eventhub import create_eventhub_kafka_read_config_plain, create_eventhub_kafka_read_stream
from libs.io.write_stream import write_to_delta_table
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def ingest_customer_orders(
    spark: SparkSession,
    namespace: str,
    topic: str,
    connection_string: str,
    checkpoints_path: str,
    table_path: str
):
    kafka_options = create_eventhub_kafka_read_config_plain(
        namespace = namespace,
        topic = topic,
        connection_string = connection_string
    )

    # Read from Event Hub
    df = create_eventhub_kafka_read_stream(spark, kafka_options)

    df_parsed = df.select(
        col("value").cast("string"),
        col("timestamp").alias("_processed_timestamp"),
        col("offset").cast("long"),
        col("partition")
    )

    write_stream = write_to_delta_table(df=df_parsed, checkpoint_path=checkpoints_path, table_path=table_path)

    write_stream.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook invocation
# MAGIC We invoke our process if this is run as a task / job.

# COMMAND ----------

def safe_get_dbutils_secret(scope: str, key: str):
    # Safe function for when dbutils is missing (ie in a test environment)
    try:
        return dbutils.secrets.get(
            scope=scope, 
            key=key
        )
    except Exception:
        return ""

if __name__ == "__main__":
    CHECKPOINTS_CONTAINER_NAME = "checkpoints"
    STORAGE_ACCOUNT = "dbtestingstorageaccount"

    # Sources and checkpointing paths
    checkpoints_base_path = f"abfss://{CHECKPOINTS_CONTAINER_NAME}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
    checkpoints_path = f"{checkpoints_base_path}/checkpoints/orders"

    # Get connection string from Key Vault
    # NOTE: In production, use a service principal with Microsoft Entra ID (Azure AD) for secure authentication to Event Hubs.
    # Storing connection strings in secrets is better than hardcoding, but service principals are more secure and recommended.
    connection_string = safe_get_dbutils_secret(scope="key_vault-secret-scope", key="eventhub-connection-string")

    NAMESPACE_NAME = "workshopdatabrickseventhub"
    NAMESPACE_PATH = f"{NAMESPACE_NAME}.servicebus.windows.net"
    TOPIC = "databricks-events"

    # Table names
    CATALOG_NAME = "workshop_databricks_workspace"
    SCHEMA_NAME = "bronze"
    TABLE_NAME = "orders"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

    ingest_customer_orders(
        spark=spark,
        namespace=NAMESPACE_PATH,
        topic=TOPIC,
        connection_string=connection_string,
        checkpoints_path=checkpoints_path,
        table_path=f"{CATALOG_NAME}.{SCHEMA_NAME}.{TABLE_NAME}"
    )


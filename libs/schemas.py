from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType

EVENTHUB_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_ts", TimestampType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True)
])
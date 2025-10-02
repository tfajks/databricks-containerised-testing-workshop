from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import max, col
from pyspark.sql.functions import to_timestamp
from delta import DeltaTable
from pyspark.sql.functions import lit
from datetime import datetime

def get_max_processed_time(spark: SparkSession, table_path: str, timestamp_column: str = "_processed_timestamp") -> str | None:
    if spark.catalog.tableExists(table_path):
        df = spark.table(table_path)
        return df.select(max(timestamp_column)).collect()[0][0]
    return None

def filter_from_timestamp(df: DataFrame, timestamp_from: datetime | None = None, timestamp_column: str = "_processed_timestamp"):
    # Print whole dataframe for debugging
    df.show(truncate=False)
    if timestamp_from is None:
        return df
    return df.filter(col(timestamp_column) > timestamp_from)

def add_static_processing_time(df: DataFrame, timestamp_column: str = "_processed_timestamp"):
    run_timestamp = datetime.now()
    df = df.withColumn(timestamp_column, lit(run_timestamp))
    return df
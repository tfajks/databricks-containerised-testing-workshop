from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession

def update_gold_revenue_table(spark: SparkSession, table_path: str, dataframe: DataFrame):
    if spark.catalog.tableExists(table_path):
        gold_table = DeltaTable.forName(spark, table_path)

        gold_table.alias("target").merge(
            dataframe.alias("source"),
            "target.event_date = source.event_date AND target.country = source.country"
        ).whenMatchedUpdate(set={
            "daily_revenue": "target.daily_revenue + source.daily_revenue",
            "_processed_timestamp": "source._processed_timestamp"
        }).whenNotMatchedInsertAll().execute()
    else:
        # Initial load
        (dataframe
        .write
        .mode("overwrite")
        .partitionBy("event_date")
        .format("delta")
        .saveAsTable(table_path))
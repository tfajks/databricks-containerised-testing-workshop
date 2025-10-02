from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

def delta_table_atomic_upsert(
    spark: SparkSession,
    dataframe: DataFrame,
    table_name: str,
    keys: [str]
):
    """
    Performs an atomic upsert (merge) of a DataFrame into a Delta table using specified merge condition columns.

    Args:
        spark (SparkSession): The active Spark session.
        dataframe (DataFrame): The DataFrame to upsert into the Delta table.
        table_name (str): The name of the Delta table to upsert into.
        keys (list of str): List of column names to use for the merge condition.

    Returns:
        None
    """
    if not spark.catalog.tableExists(table_name):
        dataframe.write.format("delta").saveAsTable(table_name)
    else:
        if len(keys) == 0:
            raise ValueError("keys must not be empty.")

        def create_merge_condition(
                merge_condition_columns: [str]
            ):
            merge_condition = ""
            for i, column in enumerate(merge_condition_columns):
                connection = " AND " if (i < len(merge_condition_columns) - 1) else ""
                merge_condition += f"source.{column} = target.{column}{connection}"
            return merge_condition

        delta_table = DeltaTable.forName(spark, table_name)
        merge_condition = create_merge_condition(keys)

        delta_table.alias("target") \
        .merge(
            source=dataframe.alias("source"),
            condition=merge_condition
        ) \
        .whenMatchedUpdateAll() \
        .whenNotMatchedInsertAll() \
        .execute()

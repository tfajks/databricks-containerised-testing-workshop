from pyspark.sql import DataFrame
import enum

class OutputMode(enum.Enum):
    APPEND = "Append"
    COMPLETE = "Complete"

def write_to_delta_table(df: DataFrame, checkpoint_path: str, table_path: str, output_mode: OutputMode = OutputMode.APPEND):
    query = df.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpoint_path) \
    .outputMode(output_mode.value) \
    .trigger(availableNow=True) \
    .toTable(table_path)

    return query
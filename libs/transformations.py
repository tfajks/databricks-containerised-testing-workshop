from pyspark.sql import DataFrame, functions as F, Window
from libs.schemas import EVENTHUB_ORDERS_SCHEMA
from pyspark.sql.functions import from_json, col


def deduplicate_customers(customers_df: DataFrame):
    window = Window.partitionBy("customer_id").orderBy(F.col("valid_from").desc())
    customers_latest_df = (
        customers_df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )
    return customers_latest_df

def deduplicate_orders(df: DataFrame) -> DataFrame:
    window = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc())
    return (df.withColumn("rn", F.row_number().over(window))
              .filter("rn = 1")
              .drop("rn"))
    
def parse_raw_orders(orders: DataFrame) -> DataFrame:
    orders_parsed = orders.withColumn(
        "parsed",
        from_json(col("value"), EVENTHUB_ORDERS_SCHEMA)
    ).select("parsed.*", "_processed_timestamp")
    orders_parsed = orders_parsed.select(*EVENTHUB_ORDERS_SCHEMA.names, "_processed_timestamp")
    return orders_parsed

def create_customer_orders_table(orders: DataFrame, customers: DataFrame) -> DataFrame:
    df = orders.join(customers, ["customer_id"], "left")
    
    order_columns = [c for c in orders.columns if c != "_processed_timestamp"]

    return df.select(
        *order_columns,
        "first_name",
        "last_name",
        "email",
        "country"
    )
from pyspark.sql import DataFrame, functions as F

def compute_daily_revenue_from_customer_orders(df: DataFrame):
    df = (df
        .groupBy(
            F.date_trunc("day", "order_ts").alias("event_date"),
            "country"
        )
        .agg(
            F.sum("amount").alias("daily_revenue")
        )
    )
    return df.select("event_date", "country", "daily_revenue")

from pyspark.sql import DataFrame, functions as F
from functools import reduce

def validate_null_columns(df: DataFrame, columns: list[str] | None = None):
    if columns is None:
        columns = df.columns
    columns = [c for c in columns if c != "invalid_reason"]

    null_condition = reduce(lambda a, b: a | b, [F.col(f).isNull() for f in columns])
    df = df.withColumn("invalid_reason", F.when(null_condition, "null_critical_field"))
    return df

def validate_orders(df: DataFrame) -> (DataFrame, DataFrame):
    """
    Splits orders into valid and invalid DataFrames.
    Invalid rows get a reason code.
    """
    # Start with empty reason column
    df = df.withColumn("invalid_reason", F.lit(None))

    # Check none of our fields are null
    df = validate_null_columns(df)

    # Amount check
    amount_invalid = F.col("amount") <= 0
    df = df.withColumn("invalid_reason", F.when(amount_invalid & F.col("invalid_reason").isNull(), "amount_invalid")
                                     .otherwise(F.col("invalid_reason")))

    # Split valid and invalid
    invalid = df.filter(F.col("invalid_reason").isNotNull())
    valid = df.filter(F.col("invalid_reason").isNull()).drop("invalid_reason")

    return valid, invalid

def validate_customers(df: DataFrame) -> (DataFrame, DataFrame):
    # Start with empty reason column
    df = df.withColumn("invalid_reason", F.lit(None))

    # Check none of our fields are null
    df = validate_null_columns(df, ["email", "customer_id", "country", "_processed_timestamp"])

    invalid = df.filter(F.col("invalid_reason").isNotNull())
    valid = df.filter(F.col("invalid_reason").isNull()).drop("invalid_reason")
    return valid, invalid

def validate_customer_orders(df: DataFrame) -> (DataFrame, DataFrame):
    # Merge was not successful if email was not populated (mandatory field)
    df = validate_null_columns(df, ["email"])

    invalid = df.filter(F.col("invalid_reason").isNotNull())
    valid = df.filter(F.col("invalid_reason").isNull()).drop("invalid_reason")
    return valid, invalid
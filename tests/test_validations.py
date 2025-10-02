import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from pyspark.sql.functions import lit
from datetime import datetime
from libs.validations import (
    validate_null_columns,
    validate_orders,
    validate_customers,
    validate_customer_orders
)
from tests.fixtures.spark_session import spark_session as spark

class TestValidateNullColumns:
    """Test validate_null_columns function"""

    def test_validate_null_columns_all_valid(self, spark):
        """Test when all columns have values"""
        data = [("1", "cust1", 100.0), ("2", "cust2", 200.0)]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "amount"])

        result = validate_null_columns(df)

        assert "invalid_reason" in result.columns
        invalid_count = result.filter("invalid_reason IS NOT NULL").count()
        assert invalid_count == 0

    def test_validate_null_columns_with_nulls(self, spark):
        """Test when some columns have null values"""
        data = [("1", None, 100.0), ("2", "cust2", 200.0)]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "amount"])

        result = validate_null_columns(df)

        invalid_rows = result.filter("invalid_reason = 'null_critical_field'").collect()
        assert len(invalid_rows) == 1
        assert invalid_rows[0]["order_id"] == "1"

    def test_validate_null_columns_specific_columns(self, spark):
        """Test validation with specific columns only"""
        data = [("1", None, 100.0), ("2", "cust2", None)]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "amount"])

        result = validate_null_columns(df, columns=["customer_id"])

        invalid_rows = result.filter("invalid_reason = 'null_critical_field'").collect()
        assert len(invalid_rows) == 1
        assert invalid_rows[0]["order_id"] == "1"

    def test_validate_null_columns_excludes_invalid_reason(self, spark):
        """Test that invalid_reason column is excluded from validation"""
        data = [("1", "cust1", 100.0)]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "amount"])
        df = df.withColumn("invalid_reason", lit(None))

        result = validate_null_columns(df)

        invalid_count = result.filter("invalid_reason IS NOT NULL").count()
        assert invalid_count == 0


class TestValidateOrders:
    """Test validate_orders function"""

    def test_validate_orders_all_valid(self, spark):
        """Test when all orders are valid"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True)
        ])
        data = [
            ("ord1", "cust1", datetime(2024, 1, 1), 100.0, "USD"),
            ("ord2", "cust2", datetime(2024, 1, 2), 200.0, "EUR")
        ]
        df = spark.createDataFrame(data, schema)

        valid, invalid = validate_orders(df)

        assert valid.count() == 2
        assert invalid.count() == 0
        assert "invalid_reason" not in valid.columns
        assert "invalid_reason" in invalid.columns

    def test_validate_orders_with_null_fields(self, spark):
        """Test orders with null critical fields"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True)
        ])
        data = [
            ("ord1", None, datetime(2024, 1, 1), 100.0, "USD"),
            ("ord2", "cust2", datetime(2024, 1, 2), 200.0, "EUR")
        ]
        df = spark.createDataFrame(data, schema)

        valid, invalid = validate_orders(df)

        assert valid.count() == 1
        assert invalid.count() == 1
        invalid_row = invalid.collect()[0]
        assert invalid_row["invalid_reason"] == "null_critical_field"
        assert invalid_row["order_id"] == "ord1"

    def test_validate_orders_with_invalid_amount(self, spark):
        """Test orders with invalid amount (<=0)"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True)
        ])
        data = [
            ("ord1", "cust1", datetime(2024, 1, 1), 0.0, "USD"),
            ("ord2", "cust2", datetime(2024, 1, 2), -50.0, "EUR"),
            ("ord3", "cust3", datetime(2024, 1, 3), 100.0, "GBP")
        ]
        df = spark.createDataFrame(data, schema)

        valid, invalid = validate_orders(df)

        assert valid.count() == 1
        assert invalid.count() == 2
        invalid_rows = invalid.collect()
        assert all(row["invalid_reason"] == "amount_invalid" for row in invalid_rows)

    def test_validate_orders_multiple_issues(self, spark):
        """Test that null check takes precedence over amount check"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True)
        ])
        data = [
            (None, "cust1", datetime(2024, 1, 1), -10.0, "USD"),
        ]
        df = spark.createDataFrame(data, schema)

        valid, invalid = validate_orders(df)

        assert valid.count() == 0
        assert invalid.count() == 1
        invalid_row = invalid.collect()[0]
        assert invalid_row["invalid_reason"] == "null_critical_field"


class TestValidateCustomers:
    """Test validate_customers function"""

    def test_validate_customers_all_valid(self, spark):
        """Test when all customers are valid"""
        data = [
            ("cust1", "alice@example.com", "US", datetime(2024, 1, 1)),
            ("cust2", "bob@example.com", "UK", datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, ["customer_id", "email", "country", "_processed_timestamp"])

        valid, invalid = validate_customers(df)

        assert valid.count() == 2
        assert invalid.count() == 0

    def test_validate_customers_with_null_email(self, spark):
        """Test customers with null email"""
        data = [
            ("cust1", None, "US", datetime(2024, 1, 1)),
            ("cust2", "bob@example.com", "UK", datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, ["customer_id", "email", "country", "_processed_timestamp"])

        valid, invalid = validate_customers(df)

        assert valid.count() == 1
        assert invalid.count() == 1
        invalid_row = invalid.collect()[0]
        assert invalid_row["invalid_reason"] == "null_critical_field"

    def test_validate_customers_with_null_customer_id(self, spark):
        """Test customers with null customer_id"""
        data = [
            (None, "alice@example.com", "US", datetime(2024, 1, 1)),
            ("cust2", "bob@example.com", "UK", datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, ["customer_id", "email", "country", "_processed_timestamp"])

        valid, invalid = validate_customers(df)

        assert valid.count() == 1
        assert invalid.count() == 1


class TestValidateCustomerOrders:
    """Test validate_customer_orders function"""

    def test_validate_customer_orders_all_valid(self, spark):
        """Test when all customer orders are valid"""
        data = [
            ("ord1", "cust1", "alice@example.com", 100.0),
            ("ord2", "cust2", "bob@example.com", 200.0)
        ]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "email", "amount"])

        valid, invalid = validate_customer_orders(df)

        assert valid.count() == 2
        assert invalid.count() == 0

    def test_validate_customer_orders_missing_email(self, spark):
        """Test customer orders where join failed (no email)"""
        data = [
            ("ord1", "cust1", None, 100.0),
            ("ord2", "cust2", "bob@example.com", 200.0)
        ]
        df = spark.createDataFrame(data, ["order_id", "customer_id", "email", "amount"])

        valid, invalid = validate_customer_orders(df)

        assert valid.count() == 1
        assert invalid.count() == 1
        invalid_row = invalid.collect()[0]
        assert invalid_row["invalid_reason"] == "null_critical_field"
        assert invalid_row["order_id"] == "ord1"

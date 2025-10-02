import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from datetime import datetime
from libs.aggregations import compute_daily_revenue_from_customer_orders
from tests.fixtures.spark_session import spark_session as spark

class TestComputeDailyRevenueFromCustomerOrders:
    """Test compute_daily_revenue_from_customer_orders function"""

    def test_compute_daily_revenue_multiple_days_and_countries(self, spark):
        """Test aggregation across multiple days and countries"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("country", StringType(), True)
        ])
        data = [
            ("ord1", datetime(2024, 1, 1, 10, 0), 100.0, "US"),
            ("ord2", datetime(2024, 1, 1, 11, 0), 50.0, "US"),
            ("ord3", datetime(2024, 1, 1, 12, 0), 200.0, "UK"),
            ("ord4", datetime(2024, 1, 2, 10, 0), 300.0, "US"),
            ("ord5", datetime(2024, 1, 2, 11, 0), 150.0, "UK")
        ]
        df = spark.createDataFrame(data, schema)

        result = compute_daily_revenue_from_customer_orders(df)

        assert result.count() == 4
        results = result.collect()

        # Convert to dict for easy lookup
        revenue_map = {(row["event_date"], row["country"]): row["daily_revenue"] for row in results}

        assert revenue_map[(datetime(2024, 1, 1), "US")] == 150.0
        assert revenue_map[(datetime(2024, 1, 1), "UK")] == 200.0
        assert revenue_map[(datetime(2024, 1, 2), "US")] == 300.0
        assert revenue_map[(datetime(2024, 1, 2), "UK")] == 150.0

    def test_compute_daily_revenue_truncates_to_day(self, spark):
        """Test that timestamps with different times on same day are aggregated"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("country", StringType(), True)
        ])
        data = [
            ("ord1", datetime(2024, 1, 1, 0, 0, 0), 100.0, "US"),
            ("ord2", datetime(2024, 1, 1, 12, 30, 45), 200.0, "US"),
            ("ord3", datetime(2024, 1, 1, 23, 59, 59), 300.0, "US")
        ]
        df = spark.createDataFrame(data, schema)

        result = compute_daily_revenue_from_customer_orders(df)

        assert result.count() == 1
        row = result.collect()[0]
        assert row["event_date"] == datetime(2024, 1, 1)
        assert row["daily_revenue"] == 600.0

    def test_compute_daily_revenue_empty_dataframe(self, spark):
        """Test with empty DataFrame"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("country", StringType(), True)
        ])
        df = spark.createDataFrame([], schema)

        result = compute_daily_revenue_from_customer_orders(df)

        assert result.count() == 0

    def test_compute_daily_revenue_column_selection(self, spark):
        """Test that only expected columns are in result"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("country", StringType(), True),
            StructField("extra_column", StringType(), True)
        ])
        data = [
            ("ord1", datetime(2024, 1, 1), 100.0, "US", "extra_data")
        ]
        df = spark.createDataFrame(data, schema)

        result = compute_daily_revenue_from_customer_orders(df)

        assert set(result.columns) == {"event_date", "country", "daily_revenue"}

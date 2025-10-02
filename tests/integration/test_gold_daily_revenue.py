"""Integration tests for gold.daily_revenue notebook"""
import pytest
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, DateType
from datetime import datetime, date
from notebooks.gold.daily_revenue import compute_new_daily_revenue
from tests.fixtures.spark_session import spark_session as spark


class TestComputeNewDailyRevenue:
    """Integration tests for the daily revenue computation notebook"""

    @pytest.fixture
    def silver_customer_orders_table(self, spark):
        """Create a silver customer_orders table with test data"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("country", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])

        test_data = [
            # Day 1 - US orders
            ("ord_001", "cust_001", "alice@example.com", "US",
             datetime(2024, 1, 1, 10, 0, 0), 100.0, "USD", datetime(2024, 1, 1, 14, 0, 0)),
            ("ord_002", "cust_002", "bob@example.com", "US",
             datetime(2024, 1, 1, 11, 0, 0), 150.0, "USD", datetime(2024, 1, 1, 14, 0, 0)),

            # Day 1 - UK orders
            ("ord_003", "cust_003", "charlie@example.com", "UK",
             datetime(2024, 1, 1, 12, 0, 0), 200.0, "GBP", datetime(2024, 1, 1, 14, 0, 0)),

            # Day 2 - US orders
            ("ord_004", "cust_001", "alice@example.com", "US",
             datetime(2024, 1, 2, 10, 0, 0), 300.0, "USD", datetime(2024, 1, 2, 14, 0, 0)),

            # Day 2 - UK orders
            ("ord_005", "cust_003", "charlie@example.com", "UK",
             datetime(2024, 1, 2, 11, 0, 0), 250.0, "GBP", datetime(2024, 1, 2, 14, 0, 0))
        ]

        df = spark.createDataFrame(test_data, schema)
        customer_orders_table = "test_gold_daily_revenue_silver_customer_orders"
        # Save as delta
        df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(customer_orders_table)

        return customer_orders_table

    @pytest.fixture
    def empty_gold_daily_revenue_table(self, spark):
        """Create empty gold daily_revenue table"""
        schema = StructType([
            StructField("event_date", DateType(), True),
            StructField("country", StringType(), True),
            StructField("daily_revenue", DoubleType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])

        daily_revenue_table = "test_gold_daily_revenue_gold_daily_revenue"

        # Create empty table
        empty_df = spark.createDataFrame([], schema)
        # Save as delta
        empty_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(daily_revenue_table)

        return daily_revenue_table

    def test_compute_daily_revenue_basic(self, spark, silver_customer_orders_table, empty_gold_daily_revenue_table):
        """Test basic daily revenue computation and aggregation"""
        compute_new_daily_revenue(
            spark=spark,
            target_table=empty_gold_daily_revenue_table,
            source_table=silver_customer_orders_table
        )

        # Check daily revenue table
        result_df = spark.table(empty_gold_daily_revenue_table)
        assert result_df.count() == 4  # 2 days x 2 countries

        # Verify schema
        assert "event_date" in result_df.columns
        assert "country" in result_df.columns
        assert "daily_revenue" in result_df.columns
        assert "_processed_timestamp" in result_df.columns

        # Verify aggregations
        us_day1 = result_df.filter("event_date = '2024-01-01' AND country = 'US'").collect()[0]
        assert us_day1["daily_revenue"] == 250.0  # 100 + 150

        uk_day1 = result_df.filter("event_date = '2024-01-01' AND country = 'UK'").collect()[0]
        assert uk_day1["daily_revenue"] == 200.0

        us_day2 = result_df.filter("event_date = '2024-01-02' AND country = 'US'").collect()[0]
        assert us_day2["daily_revenue"] == 300.0

        uk_day2 = result_df.filter("event_date = '2024-01-02' AND country = 'UK'").collect()[0]
        assert uk_day2["daily_revenue"] == 250.0

    def test_compute_daily_revenue_incremental(self, spark, silver_customer_orders_table, empty_gold_daily_revenue_table):
        """Test incremental processing - only new orders are aggregated"""
        # First run
        compute_new_daily_revenue(
            spark=spark,
            target_table=empty_gold_daily_revenue_table,
            source_table=silver_customer_orders_table
        )

        # Add new orders to silver_customer_orders
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("country", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])

        new_order_date = datetime.now()

        new_data = [
            # Day 3 - new orders
            ("ord_006", "cust_001", "alice@example.com", "US",
             new_order_date, 400.0, "USD", new_order_date),
            ("ord_007", "cust_004", "diana@example.com", "FR",
             new_order_date, 350.0, "EUR", new_order_date)
        ]

        new_df = spark.createDataFrame(new_data, schema)
        new_df.write.format("delta").mode("append").saveAsTable(silver_customer_orders_table)

        # Second run - should only process new orders
        compute_new_daily_revenue(
            spark=spark,
            target_table=empty_gold_daily_revenue_table,
            source_table=silver_customer_orders_table
        )

        # Check that new daily revenue was added
        result_df = spark.table(empty_gold_daily_revenue_table)
        assert result_df.count() == 6  # 4 from before + 2 new (day 3: US, FR)

        # Verify new data
        us_day3 = result_df.filter(f"event_date = '{new_order_date.date()}' AND country = 'US'").collect()[0]
        assert us_day3["daily_revenue"] == 400.0

        fr_day3 = result_df.filter(f"event_date = '{new_order_date.date()}' AND country = 'FR'").collect()[0]
        assert fr_day3["daily_revenue"] == 350.0


    def test_compute_daily_revenue_multiple_countries(self, spark, silver_customer_orders_table, empty_gold_daily_revenue_table):
        """Test revenue computation across multiple countries on same day"""
        # Create customer orders with many countries
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("country", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])

        test_data = [
            ("ord_001", "cust_001", "a@ex.com", "US", datetime(2024, 1, 1, 10, 0, 0), 100.0, "USD", datetime(2024, 1, 1, 14, 0, 0)),
            ("ord_002", "cust_002", "b@ex.com", "UK", datetime(2024, 1, 1, 10, 0, 0), 200.0, "GBP", datetime(2024, 1, 1, 14, 0, 0)),
            ("ord_003", "cust_003", "c@ex.com", "FR", datetime(2024, 1, 1, 10, 0, 0), 300.0, "EUR", datetime(2024, 1, 1, 14, 0, 0)),
            ("ord_004", "cust_004", "d@ex.com", "DE", datetime(2024, 1, 1, 10, 0, 0), 400.0, "EUR", datetime(2024, 1, 1, 14, 0, 0)),
            ("ord_005", "cust_005", "e@ex.com", "CA", datetime(2024, 1, 1, 10, 0, 0), 500.0, "CAD", datetime(2024, 1, 1, 14, 0, 0))
        ]

        df = spark.createDataFrame(test_data, schema)
        df.write.format("delta").mode("overwrite").saveAsTable(silver_customer_orders_table)

        compute_new_daily_revenue(
            spark=spark,
            target_table=empty_gold_daily_revenue_table,
            source_table=silver_customer_orders_table
        )

        # Verify all countries are represented
        result_df = spark.table(empty_gold_daily_revenue_table)
        assert result_df.count() == 5

        countries = [row["country"] for row in result_df.collect()]
        assert set(countries) == {"US", "UK", "FR", "DE", "CA"}

        # Verify revenues
        revenues = {row["country"]: row["daily_revenue"] for row in result_df.collect()}
        assert revenues["US"] == 100.0
        assert revenues["UK"] == 200.0
        assert revenues["FR"] == 300.0
        assert revenues["DE"] == 400.0
        assert revenues["CA"] == 500.0

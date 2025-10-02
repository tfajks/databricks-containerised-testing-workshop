"""Integration tests for silver.orders notebook"""
import pytest
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from datetime import datetime
from notebooks.silver.orders import validate_orders_in_silver
from tests.fixtures.spark_session import spark_session as spark


class TestValidateOrdersInSilver:
    """Integration tests for the orders validation notebook"""
    bronze_schema = StructType([
        StructField("value", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])
    
    silver_schema_valid = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    silver_schema_invalid = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("invalid_reason", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    @pytest.fixture
    def bronze_orders_table(self, spark):
        """Create a bronze orders table with test data (raw JSON from EventHub)"""

        test_data = [
            ('{"order_id": "ord_001", "customer_id": "cust_001", "order_ts": "2024-01-01T10:00:00", "amount": 100.0, "currency": "USD"}',
             datetime(2024, 1, 1, 10, 0, 0)),
            ('{"order_id": "ord_002", "customer_id": "cust_002", "order_ts": "2024-01-01T11:00:00", "amount": 200.0, "currency": "EUR"}',
             datetime(2024, 1, 1, 11, 0, 0)),
            ('{"order_id": "ord_003", "customer_id": "cust_003", "order_ts": "2024-01-01T12:00:00", "amount": -50.0, "currency": "GBP"}',
             datetime(2024, 1, 1, 12, 0, 0)),  # Invalid - negative amount
            ('{"order_id": "ord_001", "customer_id": "cust_001", "order_ts": "2024-01-01T13:00:00", "amount": 150.0, "currency": "USD"}',
             datetime(2024, 1, 1, 13, 0, 0))  # Duplicate order_id
        ]

        df = spark.createDataFrame(test_data, self.bronze_schema)
        bronze_table = "test_silver_orders_bronze_orders"
        # Save as delta
        df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(bronze_table)

        return bronze_table

    @pytest.fixture
    def empty_silver_tables(self, spark):
        """Create empty silver tables for first run"""

        orders_table = "test_silver_orders_silver_orders"
        orders_invalid_table = "test_silver_orders_silver_orders_invalid"

        # Create empty tables
        empty_df = spark.createDataFrame([], self.silver_schema_valid)
        empty_invalid = spark.createDataFrame([], self.silver_schema_invalid)
        # Save as delta
        empty_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(orders_table)
        empty_invalid.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(orders_invalid_table)

        return {
            "orders": orders_table,
            "orders_invalid": orders_invalid_table
        }

    def test_validate_orders_basic(self, spark, bronze_orders_table, empty_silver_tables):
        """Test basic order validation, parsing, and deduplication"""
        validate_orders_in_silver(
            spark=spark,
            target_orders_table=empty_silver_tables["orders"],
            target_invalid_orders_table=empty_silver_tables["orders_invalid"],
            source_orders_table=bronze_orders_table
        )

        # Check valid orders table
        valid_df = spark.table(empty_silver_tables["orders"])
        assert valid_df.count() == 2  # ord_001 (deduplicated), ord_002

        # Verify schema transformation from JSON
        assert "order_id" in valid_df.columns
        assert "customer_id" in valid_df.columns
        assert "amount" in valid_df.columns
        assert "currency" in valid_df.columns
        assert "order_ts" in valid_df.columns

        # Check that deduplication kept the latest record
        ord_001 = valid_df.filter("order_id = 'ord_001'").collect()[0]
        assert ord_001["amount"] == 150.0  # Latest amount

        # Check invalid orders table
        invalid_df = spark.table(empty_silver_tables["orders_invalid"])
        assert invalid_df.count() == 1  # ord_003 with negative amount

        invalid_order = invalid_df.collect()[0]
        assert invalid_order["order_id"] == "ord_003"
        assert invalid_order["invalid_reason"] == "amount_invalid"

    def test_validate_orders_incremental(self, spark, bronze_orders_table, empty_silver_tables):
        """Test incremental processing - only new orders are processed"""
        # First run
        validate_orders_in_silver(
            spark=spark,
            target_orders_table=empty_silver_tables["orders"],
            target_invalid_orders_table=empty_silver_tables["orders_invalid"],
            source_orders_table=bronze_orders_table
        )

        # Add new orders to bronze
        schema = StructType([
            StructField("value", StringType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])

        new_data = [
            ('{"order_id": "ord_004", "customer_id": "cust_004", "order_ts": "2024-01-02T10:00:00", "amount": 300.0, "currency": "USD"}',
             datetime.now()),
            ('{"order_id": "ord_005", "customer_id": "cust_005", "order_ts": "2024-01-02T11:00:00", "amount": 250.0, "currency": "EUR"}',
             datetime.now())
        ]

        new_df = spark.createDataFrame(new_data, schema)
        new_df.write.format("delta").mode("append").saveAsTable(bronze_orders_table)

        # Second run - should only process new orders
        validate_orders_in_silver(
            spark=spark,
            target_orders_table=empty_silver_tables["orders"],
            target_invalid_orders_table=empty_silver_tables["orders_invalid"],
            source_orders_table=bronze_orders_table
        )

        # Check that new orders were added
        valid_df = spark.table(empty_silver_tables["orders"])
        assert valid_df.count() == 4  # ord_001, ord_002, ord_004, ord_005

    def test_validate_orders_json_parsing(self, spark, bronze_orders_table, empty_silver_tables):
        """Test JSON parsing from EventHub format"""

        validate_orders_in_silver(
            spark=spark,
            target_orders_table=empty_silver_tables["orders"],
            target_invalid_orders_table=empty_silver_tables["orders_invalid"],
            source_orders_table=bronze_orders_table
        )

        # Verify parsing worked correctly
        result_df = spark.table(empty_silver_tables["orders"])
        assert result_df.count() == 2

        # Find where order_id is ord_001 (the deduplicated one)
        result_df = result_df.filter("order_id = 'ord_001'")
        assert result_df.count() == 1
        # The amount should be 150.0 as per the latest record:
        assert result_df.collect()[0]["amount"] == 150.0
        # The order_ts should be "2024-01-01T13:00:
        # So the full record should be:
        assert result_df.collect()[0]["customer_id"] == "cust_001"
        assert result_df.collect()[0]["currency"] == "USD"
        assert result_df.collect()[0]["order_ts"] == datetime(2024, 1, 1, 13, 0, 0)

    def test_validate_orders_all_invalid(self, spark, bronze_orders_table, empty_silver_tables):
        """Test when all orders are invalid"""
        test_data = [
            ('{"order_id": "ord_001", "customer_id": "cust_001", "order_ts": "2024-01-01T10:00:00", "amount": 0.0, "currency": "USD"}',
             datetime(2024, 1, 1, 10, 0, 0)),
            ('{"order_id": "ord_002", "customer_id": "cust_002", "order_ts": "2024-01-01T11:00:00", "amount": -100.0, "currency": "EUR"}',
             datetime(2024, 1, 1, 11, 0, 0))
        ]

        df = spark.createDataFrame(test_data, self.bronze_schema)
        bronze_table = bronze_orders_table
        # Save as delta
        df.write.format("delta").mode("overwrite").saveAsTable(bronze_table)

        validate_orders_in_silver(
            spark=spark,
            target_orders_table=empty_silver_tables["orders"],
            target_invalid_orders_table=empty_silver_tables["orders_invalid"],
            source_orders_table=bronze_table
        )

        # Check that valid table is empty
        valid_df = spark.table(empty_silver_tables["orders"])
        assert valid_df.count() == 0

        # Check that all orders are in invalid table
        invalid_df = spark.table(empty_silver_tables["orders_invalid"])
        assert invalid_df.count() == 2

"""Integration tests for silver.customer_orders notebook"""
import pytest
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from datetime import datetime
from notebooks.silver.customer_orders import merge_customers_and_orders
from tests.fixtures.spark_session import spark_session as spark


class TestMergeCustomersAndOrders:
    """Integration tests for the customer_orders merge notebook"""
    customers_silver_schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    orders_silver_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    customer_orders_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    customer_orders_invalid_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("invalid_reason", StringType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    @pytest.fixture
    def silver_customers_table(self, spark):
        """Create a silver customers table with test data"""


        test_data = [
            ("cust_001", "alice@example.com", "alice", "smith", "US", datetime(2024, 1, 1, 10, 0, 0)),
            ("cust_002", "bob@example.com", "bob", "smith", "UK", datetime(2024, 1, 1, 11, 0, 0)),
            ("cust_003", "charlie@example.com", "charlie", "smith", "CA", datetime(2024, 1, 1, 12, 0, 0))
        ]

        df = spark.createDataFrame(test_data, self.customers_silver_schema)
        customers_table = "test_silver_customer_orders_silver_customers"
        # Save as delta
        df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(customers_table)

        return customers_table

    @pytest.fixture
    def silver_orders_table(self, spark):
        """Create a silver orders table with test data"""


        test_data = [
            ("ord_001", "cust_001", datetime(2024, 1, 1, 14, 0, 0), 100.0, "USD", datetime(2024, 1, 1, 14, 0, 0)),
            ("ord_002", "cust_002", datetime(2024, 1, 1, 15, 0, 0), 200.0, "GBP", datetime(2024, 1, 1, 15, 0, 0)),
            ("ord_003", "cust_999", datetime(2024, 1, 1, 16, 0, 0), 150.0, "EUR", datetime(2024, 1, 1, 16, 0, 0))  # Customer doesn't exist
        ]

        df = spark.createDataFrame(test_data, self.orders_silver_schema)
        orders_table = "test_silver_customer_orders_silver_orders"
        # Save as delta
        df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(orders_table)

        return orders_table

    @pytest.fixture
    def empty_customer_orders_tables(self, spark):
        """Create empty customer_orders tables for first run"""
        # Schema will include order and customer fields merged

        customer_orders_table = "test_silver_customer_orders_silver_customer_orders"
        customer_orders_invalid_table = "test_silver_customer_orders_silver_customer_orders_invalid"

        # Create empty tables
        empty_df = spark.createDataFrame([], self.customer_orders_schema)
        empty_invalid_df = spark.createDataFrame([], self.customer_orders_invalid_schema)
        # Save as delta
        empty_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(customer_orders_table)
        empty_invalid_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(customer_orders_invalid_table)

        return {
            "customer_orders": customer_orders_table,
            "customer_orders_invalid": customer_orders_invalid_table
        }

    def test_merge_customers_and_orders_basic(self, spark, silver_customers_table, silver_orders_table, empty_customer_orders_tables):
        """Test basic merge of customers and orders"""
        merge_customers_and_orders(
            spark=spark,
            target_customer_orders_table=empty_customer_orders_tables["customer_orders"],
            target_customer_orders_invalid_table=empty_customer_orders_tables["customer_orders_invalid"],
            source_orders_table=silver_orders_table,
            source_customers_table=silver_customers_table
        )

        # Check valid customer_orders table
        valid_df = spark.table(empty_customer_orders_tables["customer_orders"])
        assert valid_df.count() == 2  # ord_001 and ord_002 have matching customers

        # Verify merge worked correctly
        ord_001 = valid_df.filter("order_id = 'ord_001'").collect()[0]
        assert ord_001["customer_id"] == "cust_001"
        assert ord_001["email"] == "alice@example.com"
        assert ord_001["country"] == "US"
        assert ord_001["amount"] == 100.0

        # Check invalid customer_orders table (orders without matching customers)
        invalid_df = spark.table(empty_customer_orders_tables["customer_orders_invalid"])
        assert invalid_df.count() == 1  # ord_003 has no matching customer

        invalid_order = invalid_df.collect()[0]
        assert invalid_order["order_id"] == "ord_003"
        assert invalid_order["invalid_reason"] == "null_critical_field"

    def test_merge_customers_and_orders_incremental(self, spark, silver_customers_table, silver_orders_table, empty_customer_orders_tables):
        """Test incremental processing - only new orders are processed"""
        # First run
        merge_customers_and_orders(
            spark=spark,
            target_customer_orders_table=empty_customer_orders_tables["customer_orders"],
            target_customer_orders_invalid_table=empty_customer_orders_tables["customer_orders_invalid"],
            source_orders_table=silver_orders_table,
            source_customers_table=silver_customers_table
        )

        # Add new orders to silver_orders
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])

        new_data = [
            ("ord_004", "cust_003", datetime(2024, 1, 2, 10, 0, 0), 300.0, "USD", datetime.now()),
            ("ord_005", "cust_001", datetime(2024, 1, 2, 11, 0, 0), 250.0, "EUR", datetime.now())
        ]

        new_df = spark.createDataFrame(new_data, schema)
        new_df.write.format("delta").mode("append").saveAsTable(silver_orders_table)

        # Second run - should only process new orders
        merge_customers_and_orders(
            spark=spark,
            target_customer_orders_table=empty_customer_orders_tables["customer_orders"],
            target_customer_orders_invalid_table=empty_customer_orders_tables["customer_orders_invalid"],
            source_orders_table=silver_orders_table,
            source_customers_table=silver_customers_table
        )

        # Check that new orders were added
        valid_df = spark.table(empty_customer_orders_tables["customer_orders"])
        assert valid_df.count() == 4  # ord_001, ord_002, ord_004, ord_005

    def test_merge_enriches_order_data(self, spark, silver_customers_table, silver_orders_table, empty_customer_orders_tables):
        """Test that the merge enriches order data with customer information"""
        merge_customers_and_orders(
            spark=spark,
            target_customer_orders_table=empty_customer_orders_tables["customer_orders"],
            target_customer_orders_invalid_table=empty_customer_orders_tables["customer_orders_invalid"],
            source_orders_table=silver_orders_table,
            source_customers_table=silver_customers_table
        )

        valid_df = spark.table(empty_customer_orders_tables["customer_orders"])

        # Verify that customer fields are present
        assert "email" in valid_df.columns
        assert "country" in valid_df.columns

        # Verify enrichment worked correctly
        ord_002 = valid_df.filter("order_id = 'ord_002'").collect()[0]
        assert ord_002["first_name"] == "bob"
        assert ord_002["last_name"] == "smith"
        assert ord_002["email"] == "bob@example.com"
        assert ord_002["country"] == "UK"
        assert ord_002["amount"] == 200.0

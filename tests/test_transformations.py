import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from datetime import datetime
from libs.transformations import (
    deduplicate_customers,
    deduplicate_orders,
    parse_raw_orders,
    create_customer_orders_table
)
from tests.fixtures.spark_session import spark_session as spark
from datetime import datetime

class TestDeduplicateCustomers:
    """Test deduplicate_customers function"""

    def test_deduplicate_customers_no_duplicates(self, spark):
        """Test when there are no duplicate customers"""
        data = [
            ("cust1", "alice@example.com", datetime(2024, 1, 1)),
            ("cust2", "bob@example.com", datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, ["customer_id", "email", "valid_from"])

        result = deduplicate_customers(df)

        assert result.count() == 2

    def test_deduplicate_customers_with_duplicates(self, spark):
        """Test deduplication keeps the latest record per customer_id"""
        data = [
            ("cust1", "alice@example.com", datetime(2024, 1, 1)),
            ("cust1", "alice.new@example.com", datetime(2024, 1, 5)),
            ("cust1", "alice.old@example.com", datetime(2024, 1, 3)),
            ("cust2", "bob@example.com", datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, ["customer_id", "email", "valid_from"])

        result = deduplicate_customers(df)

        assert result.count() == 2
        cust1_row = result.filter("customer_id = 'cust1'").collect()[0]
        assert cust1_row["email"] == "alice.new@example.com"
        assert cust1_row["valid_from"] == datetime(2024, 1, 5)

    def test_deduplicate_customers_all_same_customer(self, spark):
        """Test deduplication with multiple versions of same customer"""
        data = [
            ("cust1", "v1@example.com", datetime(2024, 1, 1)),
            ("cust1", "v2@example.com", datetime(2024, 1, 2)),
            ("cust1", "v3@example.com", datetime(2024, 1, 3))
        ]
        df = spark.createDataFrame(data, ["customer_id", "email", "valid_from"])

        result = deduplicate_customers(df)

        assert result.count() == 1
        row = result.collect()[0]
        assert row["email"] == "v3@example.com"


class TestDeduplicateOrders:
    """Test deduplicate_orders function"""

    def test_deduplicate_orders_no_duplicates(self, spark):
        """Test when there are no duplicate orders"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True)
        ])
        data = [
            ("ord1", "cust1", datetime(2024, 1, 1), 100.0),
            ("ord2", "cust2", datetime(2024, 1, 2), 200.0)
        ]
        df = spark.createDataFrame(data, schema)

        result = deduplicate_orders(df)

        assert result.count() == 2

    def test_deduplicate_orders_with_duplicates(self, spark):
        """Test deduplication keeps the latest record per order_id"""
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True)
        ])
        data = [
            ("ord1", "cust1", datetime(2024, 1, 1, 10, 0), 100.0),
            ("ord1", "cust1", datetime(2024, 1, 1, 12, 0), 150.0),
            ("ord2", "cust2", datetime(2024, 1, 2), 200.0)
        ]
        df = spark.createDataFrame(data, schema)

        result = deduplicate_orders(df)

        assert result.count() == 2
        ord1_row = result.filter("order_id = 'ord1'").collect()[0]
        assert ord1_row["amount"] == 150.0
        assert ord1_row["order_ts"] == datetime(2024, 1, 1, 12, 0)

class TestParseRawOrders:
    """Test parse_raw_orders function"""

    def test_parse_raw_orders_valid_json(self, spark):
        """Test parsing valid JSON orders"""
        import json

        order1 = {
            "order_id": "ord1",
            "customer_id": "cust1",
            "order_ts": "2024-01-01T10:00:00.000Z",
            "amount": 100.0,
            "currency": "USD"
        }
        order2 = {
            "order_id": "ord2",
            "customer_id": "cust2",
            "order_ts": "2024-01-02T11:00:00.000Z",
            "amount": 200.0,
            "currency": "EUR"
        }

        data = [
            (json.dumps(order1), datetime(2024, 1, 1)),
            (json.dumps(order2), datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, ["value", "_processed_timestamp"])

        result = parse_raw_orders(df)

        assert result.count() == 2
        assert set(result.columns) == {
            "order_id", "customer_id", "order_ts", "amount", "currency", "_processed_timestamp"
        }

        rows = result.collect()
        assert rows[0]["order_id"] == "ord1"
        assert rows[0]["customer_id"] == "cust1"
        assert rows[0]["amount"] == 100.0
        assert rows[0]["currency"] == "USD"
        assert rows[0]["order_ts"] == datetime.fromisoformat("2024-01-01T10:00:00.000+00:00").replace(tzinfo=None)

    def test_parse_raw_orders_preserves_processed_timestamp(self, spark):
        """Test that _processed_timestamp is preserved"""
        import json

        order = {
            "order_id": "ord1",
            "customer_id": "cust1",
            "order_ts": "2024-01-01T10:00:00.000Z",
            "amount": 100.0,
            "currency": "USD"
        }

        processed_ts = datetime(2024, 1, 10, 12, 30)
        data = [(json.dumps(order), processed_ts)]
        df = spark.createDataFrame(data, ["value", "_processed_timestamp"])

        result = parse_raw_orders(df)

        row = result.collect()[0]
        assert row["_processed_timestamp"] == processed_ts

class TestCreateCustomerOrdersTable:
    """Test create_customer_orders_table function"""

    def test_create_customer_orders_table_successful_join(self, spark):
        """Test successful join of orders and customers"""
        orders_data = [
            ("ord1", "cust1", 100.0, datetime(2024, 1, 1)),
            ("ord2", "cust2", 200.0, datetime(2024, 1, 2))
        ]
        orders_df = spark.createDataFrame(
            orders_data,
            ["order_id", "customer_id", "amount", "_processed_timestamp"]
        )

        customers_data = [
            ("cust1", "Alice", "Smith", "alice@example.com", "US"),
            ("cust2", "Bob", "Jones", "bob@example.com", "UK")
        ]
        customers_df = spark.createDataFrame(
            customers_data,
            ["customer_id", "first_name", "last_name", "email", "country"]
        )

        result = create_customer_orders_table(orders_df, customers_df)

        assert result.count() == 2
        expected_columns = {
            "order_id", "customer_id", "amount",
            "first_name", "last_name", "email", "country"
        }
        assert set(result.columns) == expected_columns

        row = result.filter("order_id = 'ord1'").collect()[0]
        assert row["customer_id"] == "cust1"
        assert row["amount"] == 100.0
        assert row["email"] == "alice@example.com"
        assert row["first_name"] == "Alice"
        assert row["last_name"] == "Smith"
        assert row["country"] == "US"

    def test_create_customer_orders_table_left_join_missing_customer(self, spark):
        """Test left join behavior when customer doesn't exist"""
        orders_data = [
            ("ord1", "cust1", 100.0, datetime(2024, 1, 1)),
            ("ord2", "cust999", 200.0, datetime(2024, 1, 2))
        ]
        orders_df = spark.createDataFrame(
            orders_data,
            ["order_id", "customer_id", "amount", "_processed_timestamp"]
        )

        customers_data = [
            ("cust1", "Alice", "Smith", "alice@example.com", "US")
        ]
        customers_df = spark.createDataFrame(
            customers_data,
            ["customer_id", "first_name", "last_name", "email", "country"]
        )

        result = create_customer_orders_table(orders_df, customers_df)

        assert result.count() == 2

        ord2_row = result.filter("order_id = 'ord2'").collect()[0]
        assert ord2_row["email"] is None
        assert ord2_row["first_name"] is None
        assert ord2_row["last_name"] is None
        assert ord2_row["country"] is None

    def test_create_customer_orders_table_excludes_processed_timestamp(self, spark):
        """Test that _processed_timestamp is not included in final output"""
        orders_data = [
            ("ord1", "cust1", 100.0, datetime(2024, 1, 1))
        ]
        orders_df = spark.createDataFrame(
            orders_data,
            ["order_id", "customer_id", "amount", "_processed_timestamp"]
        )

        customers_data = [
            ("cust1", "Alice", "Smith", "alice@example.com", "US")
        ]
        customers_df = spark.createDataFrame(
            customers_data,
            ["customer_id", "first_name", "last_name", "email", "country"]
        )

        result = create_customer_orders_table(orders_df, customers_df)

        assert "_processed_timestamp" not in result.columns

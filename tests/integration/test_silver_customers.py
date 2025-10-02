"""Integration tests for silver.customers notebook"""
import pytest
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from datetime import datetime
from notebooks.silver.customers import validate_customers_in_silver
from tests.fixtures.spark_session import spark_session as spark


class TestValidateCustomersInSilver:
    bronze_schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    """Integration tests for the customer validation notebook"""
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])
    schema_invalid = StructType([
        StructField("customer_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("invalid_reason", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("_processed_timestamp", TimestampType(), True)
    ])

    @pytest.fixture
    def bronze_customers_table(self, spark):
        """Create a bronze customers table with test data"""
        test_data = [
            ("cust_001", "alice@example.com", "US", datetime(2024, 1, 1, 10, 0, 0), datetime(2024, 1, 1, 10, 0, 0)),
            ("cust_002", "bob@example.com", "UK", datetime(2024, 1, 1, 11, 0, 0), datetime(2024, 1, 1, 11, 0, 0)),
            ("cust_003", None, "CA", datetime(2024, 1, 1, 12, 0, 0), datetime(2024, 1, 1, 12, 0, 0)),  # Invalid - null email
            ("cust_001", "alice.updated@example.com", "US", datetime(2024, 1, 1, 13, 0, 0), datetime(2024, 1, 1, 13, 0, 0))  # Duplicate
        ]

        df = spark.createDataFrame(test_data, self.schema)
        bronze_table = "test_silver_customers_bronze_customers"
        # Save as delta
        df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(bronze_table)

        return bronze_table

    @pytest.fixture
    def empty_silver_tables(self, spark):
        """Create empty silver tables for first run"""

        customers_table = "test_silver_customers_silver_customers"
        customers_invalid_table = "test_silver_customers_silver_customers_invalid"

        # Create empty tables
        empty_df = spark.createDataFrame([], self.schema)
        empty_df_invalid = spark.createDataFrame([], self.schema_invalid)
        # Save as delta
        empty_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(customers_table)
        empty_df_invalid.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(customers_invalid_table)

        return {
            "customers": customers_table,
            "customers_invalid": customers_invalid_table
        }

    def test_validate_customers_basic(self, spark, bronze_customers_table, empty_silver_tables):
        """Test basic customer validation and deduplication"""
        validate_customers_in_silver(
            spark=spark,
            target_customers_table=empty_silver_tables["customers"],
            target_customers_invalid_table=empty_silver_tables["customers_invalid"],
            source_customers_table=bronze_customers_table
        )

        # Check valid customers table
        valid_df = spark.table(empty_silver_tables["customers"])
        assert valid_df.count() == 2  # cust_001 (deduplicated), cust_002

        # Check that deduplication kept the latest record
        cust_001 = valid_df.filter("customer_id = 'cust_001'").collect()[0]
        assert cust_001["email"] == "alice.updated@example.com"  # Latest email

        # Check invalid customers table
        invalid_df = spark.table(empty_silver_tables["customers_invalid"])
        assert invalid_df.count() == 1  # cust_003 with null email

        invalid_customer = invalid_df.collect()[0]
        assert invalid_customer["customer_id"] == "cust_003"
        assert invalid_customer["invalid_reason"] == "null_critical_field"

    def test_validate_customers_incremental(self, spark, bronze_customers_table, empty_silver_tables):
        """Test incremental processing - only new customers are processed"""
        # First run
        validate_customers_in_silver(
            spark=spark,
            target_customers_table=empty_silver_tables["customers"],
            target_customers_invalid_table=empty_silver_tables["customers_invalid"],
            source_customers_table=bronze_customers_table
        )

        # Add new customers to bronze
        new_data = [
            ("cust_004", "charlie@example.com", "FR", datetime.now(), datetime.now()),
            ("cust_005", "diana@example.com", "DE", datetime.now(), datetime.now())
        ]

        new_df = spark.createDataFrame(new_data, self.schema)
        new_df.write.format("delta").mode("append").saveAsTable(bronze_customers_table)

        # Second run - should only process new customers
        validate_customers_in_silver(
            spark=spark,
            target_customers_table=empty_silver_tables["customers"],
            target_customers_invalid_table=empty_silver_tables["customers_invalid"],
            source_customers_table=bronze_customers_table
        )

        # Check that new customers were added
        valid_df = spark.table(empty_silver_tables["customers"])
        assert valid_df.count() == 4  # cust_001, cust_002, cust_004, cust_005

    def test_validate_customers_all_invalid(self, spark, bronze_customers_table, empty_silver_tables):
        """Test when all customers are invalid"""
        # Create bronze table with all invalid customers
        test_data = [
            (None, "alice@example.com", "US", datetime(2024, 1, 1, 10, 0, 0), datetime(2024, 1, 1, 10, 0, 0)),
            ("cust_002", None, "UK", datetime(2024, 1, 1, 11, 0, 0), datetime(2024, 1, 1, 11, 0, 0))
        ]

        df = spark.createDataFrame(test_data, self.schema)
        # Save as delta
        df.write.format("delta").mode("overwrite").saveAsTable(bronze_customers_table)

        validate_customers_in_silver(
            spark=spark,
            target_customers_table=empty_silver_tables["customers"],
            target_customers_invalid_table=empty_silver_tables["customers_invalid"],
            source_customers_table=bronze_customers_table
        )

        # Check that valid table is empty
        valid_df = spark.table(empty_silver_tables["customers"])
        assert valid_df.count() == 0

        # Check that all customers are in invalid table
        invalid_df = spark.table(empty_silver_tables["customers_invalid"])
        assert invalid_df.count() == 2

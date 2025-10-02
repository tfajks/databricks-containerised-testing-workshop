"""Integration tests for bronze.customers notebook"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
import tempfile
import shutil
import os
from datetime import datetime
from unittest.mock import patch
from notebooks.bronze.customers import ingest_customers_to_bronze_layer
from tests.fixtures.spark_session import spark_session as spark

class TestIngestCustomersToBronzeLayer:
    """Integration tests for the customer ingestion notebook"""

    @pytest.fixture
    def temp_dirs(self):
        """Create temporary directories for test data and checkpoints"""
        temp_base = tempfile.mkdtemp()
        data_folder = os.path.join(temp_base, "data")
        schema_location = os.path.join(temp_base, "schema")
        checkpoint_location = os.path.join(temp_base, "checkpoint")

        os.makedirs(data_folder)
        os.makedirs(schema_location)
        os.makedirs(checkpoint_location)

        yield {
            "base": temp_base,
            "data": data_folder,
            "schema": schema_location,
            "checkpoint": checkpoint_location
        }

        # Cleanup
        shutil.rmtree(temp_base, ignore_errors=True)

    @pytest.fixture
    def mock_autoloader_stream_data(self, temp_dirs, spark):
        """Create a mock autoloader streaming DataFrame from CSV files using Spark."""
        csv_folder = os.path.join(temp_dirs["data"], "csv_input")
        os.makedirs(csv_folder, exist_ok=True)

        # Create test data as a Spark DataFrame
        schema = ["customer_id", "email", "country"]
        test_data = [
            ("cust_001", "alice@example.com", "US"),
            ("cust_002", "bob@example.com", "UK")
        ]
        df = spark.createDataFrame(test_data, schema=schema)

        # Write the DataFrame to CSV files in the folder
        df.write.option("header", True).mode("overwrite").csv(csv_folder)

        # Define the schema for streaming
        streaming_schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("country", StringType(), True)
        ])

        # Create a streaming DataFrame reading from the CSV folder
        streaming_df = spark.readStream \
            .option("header", True) \
            .schema(streaming_schema) \
            .csv(csv_folder)

        yield streaming_df

        spark.sql("DROP TABLE IF EXISTS test_bronze_customers_bronze_customers")
        shutil.rmtree("/opt/spark/work-dir/spark-warehouse/test_bronze_customers_bronze_customers", ignore_errors=True)

    def test_ingest_customers_basic(self, spark, temp_dirs, mock_autoloader_stream_data):
        """Test basic customer ingestion with mocked autoloader stream"""
        table_path = "test_bronze_customers_bronze_customers"

        # Mock the autoloader read stream to return our test data
        with patch('notebooks.bronze.customers.create_autoloader_read_stream') as mock_read_stream:
            mock_read_stream.return_value = mock_autoloader_stream_data
            spark.sql("DROP TABLE IF EXISTS `default`.`test_bronze_customers_bronze_customers`")

            # Call the main function
            ingest_customers_to_bronze_layer(
                spark=spark,
                table_path=table_path,
                data_folder=temp_dirs["data"],
                data_schema=temp_dirs["schema"],
                data_checkpoint=temp_dirs["checkpoint"]
            )
        
            # Verify the data was written
            result_df = spark.table(table_path)
            assert result_df.count() == 2

            # Verify schema includes processing timestamp
            assert "_processed_timestamp" in result_df.columns

            # Verify data content
            customers = result_df.select("customer_id", "email", "country").collect()
            customer_ids = [row["customer_id"] for row in customers]
            assert "cust_001" in customer_ids
            assert "cust_002" in customer_ids

            # Verify emails
            emails = {row["customer_id"]: row["email"] for row in customers}
            assert emails["cust_001"] == "alice@example.com"
            assert emails["cust_002"] == "bob@example.com"

    def test_ingest_customers_schema(self, spark, temp_dirs, mock_autoloader_stream_data):
        """Test that customer ingestion creates correct schema with processing timestamp"""
        table_path = "test_bronze_customers_bronze_customers"

        with patch('notebooks.bronze.customers.create_autoloader_read_stream') as mock_read_stream:
            mock_read_stream.return_value = mock_autoloader_stream_data
            spark.sql("DROP TABLE IF EXISTS `default`.`test_bronze_customers_bronze_customers`")
            ingest_customers_to_bronze_layer(
                spark=spark,
                table_path=table_path,
                data_folder=temp_dirs["data"],
                data_schema=temp_dirs["schema"],
                data_checkpoint=temp_dirs["checkpoint"]
            )


            result_df = spark.table(table_path)

            # Verify schema
            assert "customer_id" in result_df.columns
            assert "email" in result_df.columns
            assert "country" in result_df.columns
            assert "_processed_timestamp" in result_df.columns

            # Verify data types
            assert str(result_df.schema["customer_id"].dataType) == "StringType()"
            assert str(result_df.schema["email"].dataType) == "StringType()"
            assert str(result_df.schema["country"].dataType) == "StringType()"

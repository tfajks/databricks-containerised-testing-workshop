"""Integration tests for bronze.orders notebook"""
import pytest
pytest.importorskip("testcontainers.kafka")
pytest.importorskip("kafka")
from testcontainers.kafka import KafkaContainer
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType
import tempfile
import shutil
import os
from datetime import datetime
from unittest.mock import patch, MagicMock
from notebooks.bronze.orders import ingest_customer_orders
from tests.fixtures.spark_session import spark_session as spark
import json

class TestIngestCustomerOrders:
    """Integration tests for the orders ingestion notebook"""
    topic_name = "TestIngestOrders"

    def _send_kafka_message(self, producer: KafkaProducer, spark_session: SparkSession):
        schema = StructType([
            StructField("value", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("offset", LongType(), True),
            StructField("partition", StringType(), True)
        ])

        test_data = [
            ('{"order_id": "ord_001", "customer_id": "cust_001", "amount": 100.0}',
             datetime(2024, 1, 1, 12, 0, 0), 0, "0"),
            ('{"order_id": "ord_002", "customer_id": "cust_002", "amount": 200.0}',
             datetime(2024, 1, 1, 12, 1, 0), 1, "0"),
            ('{"order_id": "ord_003", "customer_id": "cust_001", "amount": 150.0}',
             datetime(2024, 1, 1, 12, 2, 0), 2, "0")
        ]

        # Create DataFrame
        df = spark_session.createDataFrame(test_data, schema)

        for row in df.toJSON().collect():
            df_string = json.dumps(json.loads(row))
            producer.send(self.topic_name, bytes(df_string, "utf-8"))

        producer.flush()
        return df_string

    @pytest.fixture
    def temp_dirs(self):
        """Create temporary directories for test data and checkpoints"""
        temp_base = tempfile.mkdtemp()
        checkpoint_location = os.path.join(temp_base, "checkpoint")
        os.makedirs(checkpoint_location)

        yield {
            "base": temp_base,
            "checkpoint": checkpoint_location
        }

        # Cleanup
        shutil.rmtree(temp_base, ignore_errors=True)

    @pytest.fixture
    def mock_kafka_stream_data(self, spark):
        """Create mock Kafka stream data"""
        schema = StructType([
            StructField("value", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("offset", LongType(), True),
            StructField("partition", StringType(), True)
        ])

        test_data = [
            ('{"order_id": "ord_001", "customer_id": "cust_001", "amount": 100.0}',
             datetime(2024, 1, 1, 12, 0, 0), 0, "0"),
            ('{"order_id": "ord_002", "customer_id": "cust_002", "amount": 200.0}',
             datetime(2024, 1, 1, 12, 1, 0), 1, "0"),
            ('{"order_id": "ord_003", "customer_id": "cust_001", "amount": 150.0}',
             datetime(2024, 1, 1, 12, 2, 0), 2, "0")
        ]

        return spark.createDataFrame(test_data, schema)

    def test_ingest_orders_basic(self, spark, temp_dirs, mock_kafka_stream_data):
        """Test basic orders ingestion with mocked EventHub stream"""
        table_path = "test_bronze_orders_bronze_orders"
        spark.sql(f"DROP TABLE IF EXISTS {table_path}")
        shutil.rmtree(f"/opt/spark/work-dir/spark-warehouse/{table_path}", ignore_errors=True)

        # Mock the eventhub read stream to return our test data
        with KafkaContainer() as kafka:
            # Send the example kafka message
            broker = kafka.get_bootstrap_server()
            producer = KafkaProducer(bootstrap_servers = broker)
            self._send_kafka_message(producer, spark)

            with patch('notebooks.bronze.orders.create_eventhub_kafka_read_config_plain') as mock_config:
                mock_config.return_value = {
                    "kafka.bootstrap.servers": broker,
                    "subscribe": self.topic_name,
                    "startingOffsets": "earliest"
                }

                # Call the main function
                ingest_customer_orders(
                    spark=spark,
                    namespace="mock.servicebus.windows.net",
                    topic=self.topic_name,
                    connection_string="mock-connection-string",
                    checkpoints_path=temp_dirs["checkpoint"],
                    table_path=table_path
                )

                # Verify the data was written to the delta table
                result_df = spark.table(table_path)
                assert result_df.count() == 3

                # Verify all required columns exist
                assert "value" in result_df.columns
                assert "_processed_timestamp" in result_df.columns
                assert "offset" in result_df.columns
                assert "partition" in result_df.columns

                # Verify data integrity
                values = [json.loads(row["value"])["value"] for row in result_df.collect()]

                assert '{"order_id": "ord_001", "customer_id": "cust_001", "amount": 100.0}' in values
                assert '{"order_id": "ord_002", "customer_id": "cust_002", "amount": 200.0}' in values
                assert '{"order_id": "ord_003", "customer_id": "cust_001", "amount": 150.0}' in values

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType
from datetime import datetime
from unittest.mock import MagicMock, patch
from libs.helpers import (
    get_max_processed_time,
    filter_from_timestamp,
    add_static_processing_time
)
from tests.fixtures.spark_session import spark_session as spark

class TestGetMaxProcessedTime:
    """Test get_max_processed_time function"""

    def test_get_max_processed_time_table_exists(self, spark):
        """Test getting max timestamp from existing table"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1, 10, 0)),
            (2, datetime(2024, 1, 2, 14, 30)),
            (3, datetime(2024, 1, 1, 18, 15))
        ]
        df = spark.createDataFrame(data, schema)
        df.write.mode("overwrite").saveAsTable("test_table_max_ts")

        result = get_max_processed_time(spark, "test_table_max_ts")

        assert result == datetime(2024, 1, 2, 14, 30)

        # Cleanup
        spark.sql("DROP TABLE IF EXISTS test_table_max_ts")

    def test_get_max_processed_time_table_does_not_exist(self, spark):
        """Test when table doesn't exist"""
        result = get_max_processed_time(spark, "non_existent_table")

        assert result is None

    def test_get_max_processed_time_custom_column(self, spark):
        """Test with custom timestamp column name"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("custom_ts", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1)),
            (2, datetime(2024, 1, 5)),
            (3, datetime(2024, 1, 3))
        ]
        df = spark.createDataFrame(data, schema)
        df.write.mode("overwrite").saveAsTable("test_table_custom_ts")

        result = get_max_processed_time(spark, "test_table_custom_ts", timestamp_column="custom_ts")

        assert result == datetime(2024, 1, 5)

        # Cleanup
        spark.sql("DROP TABLE IF EXISTS test_table_custom_ts")

    def test_get_max_processed_time_empty_table(self, spark):
        """Test with empty table"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])
        df = spark.createDataFrame([], schema)
        df.write.mode("overwrite").saveAsTable("test_table_empty")

        result = get_max_processed_time(spark, "test_table_empty")

        assert result is None

        # Cleanup
        spark.sql("DROP TABLE IF EXISTS test_table_empty")


class TestFilterFromTimestamp:
    """Test filter_from_timestamp function"""

    def test_filter_from_timestamp_with_valid_timestamp(self, spark):
        """Test filtering with a valid timestamp"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1)),
            (2, datetime(2024, 1, 5)),
            (3, datetime(2024, 1, 10)),
            (4, datetime(2024, 1, 3))
        ]
        df = spark.createDataFrame(data, schema)

        result = filter_from_timestamp(df, datetime(2024, 1, 5))

        assert result.count() == 1
        row = result.collect()[0]
        assert row["id"] == 3
        assert row["_processed_timestamp"] == datetime(2024, 1, 10)

    def test_filter_from_timestamp_with_none(self, spark):
        """Test that None timestamp returns all records"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1)),
            (2, datetime(2024, 1, 5)),
            (3, datetime(2024, 1, 10))
        ]
        df = spark.createDataFrame(data, schema)

        result = filter_from_timestamp(df, None)

        assert result.count() == 3

    def test_filter_from_timestamp_custom_column(self, spark):
        """Test filtering with custom timestamp column"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("custom_ts", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1)),
            (2, datetime(2024, 1, 5)),
            (3, datetime(2024, 1, 10))
        ]
        df = spark.createDataFrame(data, schema)

        result = filter_from_timestamp(df, datetime(2024, 1, 5), timestamp_column="custom_ts")

        assert result.count() == 1
        assert result.collect()[0]["id"] == 3

    def test_filter_from_timestamp_no_matches(self, spark):
        """Test when no records match the filter"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1)),
            (2, datetime(2024, 1, 2))
        ]
        df = spark.createDataFrame(data, schema)

        result = filter_from_timestamp(df, datetime(2024, 1, 10))

        assert result.count() == 0

    def test_filter_from_timestamp_string_timestamp(self, spark):
        """Test filtering with string timestamp (implicit conversion)"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("_processed_timestamp", TimestampType(), True)
        ])
        data = [
            (1, datetime(2024, 1, 1)),
            (2, datetime(2024, 1, 5)),
            (3, datetime(2024, 1, 10))
        ]
        df = spark.createDataFrame(data, schema)

        result = filter_from_timestamp(df, "2024-01-05 00:00:00")

        assert result.count() == 1
        assert result.collect()[0]["id"] == 3


class TestAddStaticProcessingTime:
    """Test add_static_processing_time function"""

    def test_add_static_processing_time_default_column(self, spark):
        """Test adding processing time with default column name"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, schema)

        result = add_static_processing_time(df)

        assert "_processed_timestamp" in result.columns
        assert result.count() == 2

        # Check that all rows have the same timestamp
        timestamps = [row["_processed_timestamp"] for row in result.collect()]
        assert len(set(timestamps)) == 1
        assert timestamps[0] is not None

    def test_add_static_processing_time_custom_column(self, spark):
        """Test adding processing time with custom column name"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, schema)

        result = add_static_processing_time(df, timestamp_column="custom_timestamp")

        assert "custom_timestamp" in result.columns
        assert result.count() == 2

        # Check that all rows have the same timestamp
        timestamps = [row["custom_timestamp"] for row in result.collect()]
        assert len(set(timestamps)) == 1
        assert timestamps[0] is not None

    def test_add_static_processing_time_preserves_data(self, spark):
        """Test that original data is preserved"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        data = [(1, "Alice"), (2, "Bob"), (3, "Charlie")]
        df = spark.createDataFrame(data, schema)

        result = add_static_processing_time(df)

        assert result.count() == 3
        result_data = [(row["id"], row["name"]) for row in result.collect()]
        assert (1, "Alice") in result_data
        assert (2, "Bob") in result_data
        assert (3, "Charlie") in result_data

    def test_add_static_processing_time_empty_dataframe(self, spark):
        """Test with empty DataFrame"""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        df = spark.createDataFrame([], schema)

        result = add_static_processing_time(df)

        assert "_processed_timestamp" in result.columns
        assert result.count() == 0

    @patch('libs.helpers.datetime')
    def test_add_static_processing_time_uses_current_time(self, mock_datetime, spark):
        """Test that function uses current time from datetime.now()"""
        fixed_time = datetime(2024, 6, 15, 12, 30, 45)
        mock_datetime.now.return_value = fixed_time

        schema = StructType([
            StructField("id", IntegerType(), True)
        ])
        data = [(1,), (2,)]
        df = spark.createDataFrame(data, schema)

        result = add_static_processing_time(df)

        timestamps = [row["_processed_timestamp"] for row in result.collect()]
        assert all(ts == fixed_time for ts in timestamps)

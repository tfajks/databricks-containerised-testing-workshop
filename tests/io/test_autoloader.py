import pytest
from unittest.mock import MagicMock, patch, call
from libs.io.autoloader import create_autoloader_read_stream


class TestCreateAutoloaderReadStream:
    """Test create_autoloader_read_stream function"""

    def test_create_autoloader_read_stream_basic(self):
        """Test basic autoloader stream creation"""
        mock_spark = MagicMock()
        mock_stream_reader = MagicMock()
        mock_spark.readStream = mock_stream_reader

        format_type = "json"
        schema_location = "/path/to/schema"
        data_location = "/path/to/data"

        result = create_autoloader_read_stream(
            mock_spark,
            format_type,
            schema_location,
            data_location
        )

        # Verify the chain of calls
        mock_stream_reader.format.assert_called_once_with("cloudFiles")
        mock_stream_reader.format.return_value.option.assert_any_call(
            "cloudFiles.format", format_type
        )
        mock_stream_reader.format.return_value.option.return_value.option.assert_any_call(
            "cloudFiles.schemaLocation", schema_location
        )
        mock_stream_reader.format.return_value.option.return_value.option.return_value.load.assert_called_once_with(
            data_location
        )

        # Verify result is the loaded dataframe
        assert result is not None

    @pytest.mark.parametrize("format_type", ["json", "csv", "parquet", "avro"])
    def test_create_autoloader_read_stream_formats(self, format_type):
        """Test autoloader with different file formats"""
        mock_spark = MagicMock()
        mock_stream_reader = MagicMock()
        mock_spark.readStream = mock_stream_reader

        schema_location = "/schema"
        data_location = "/data"

        create_autoloader_read_stream(
            mock_spark,
            format_type,
            schema_location,
            data_location
        )

        # Check that cloudFiles.format was set with the correct format
        calls = mock_stream_reader.format.return_value.option.call_args_list
        assert call("cloudFiles.format", format_type) in calls

    def test_create_autoloader_read_stream_paths(self):
        """Test autoloader with different paths"""
        mock_spark = MagicMock()
        mock_stream_reader = MagicMock()
        mock_spark.readStream = mock_stream_reader

        schema_location = "abfss://container@storage.dfs.core.windows.net/schemas/"
        data_location = "abfss://container@storage.dfs.core.windows.net/raw/"

        create_autoloader_read_stream(
            mock_spark,
            "json",
            schema_location,
            data_location
        )

        # Verify schema location option
        calls = mock_stream_reader.format.return_value.option.return_value.option.call_args_list
        assert call("cloudFiles.schemaLocation", schema_location) in calls

        # Verify load was called with data location
        mock_stream_reader.format.return_value.option.return_value.option.return_value.load.assert_called_once_with(
            data_location
        )

    def test_create_autoloader_read_stream_returns_dataframe(self):
        """Test that function returns the loaded streaming DataFrame"""
        mock_spark = MagicMock()
        mock_df = MagicMock()
        mock_spark.readStream.format.return_value.option.return_value.option.return_value.load.return_value = mock_df

        result = create_autoloader_read_stream(
            mock_spark,
            "json",
            "/schema",
            "/data"
        )

        assert result == mock_df

    def test_create_autoloader_read_stream_uses_cloudfiles_format(self):
        """Test that cloudFiles format is always used"""
        mock_spark = MagicMock()
        mock_stream_reader = MagicMock()
        mock_spark.readStream = mock_stream_reader

        create_autoloader_read_stream(
            mock_spark,
            "parquet",
            "/schema",
            "/data"
        )

        # Verify that format("cloudFiles") is called, not format("parquet")
        mock_stream_reader.format.assert_called_once_with("cloudFiles")

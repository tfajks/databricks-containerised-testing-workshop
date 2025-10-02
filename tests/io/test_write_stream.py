import pytest
from unittest.mock import MagicMock, call
from libs.io.write_stream import write_to_delta_table, OutputMode


class TestWriteToDeltaTable:
    """Test write_to_delta_table function"""

    def test_write_to_delta_table_default_mode(self):
        """Test writing to delta table with default append mode"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        checkpoint_path = "/checkpoint/path"
        table_path = "catalog.schema.table"

        result = write_to_delta_table(mock_df, checkpoint_path, table_path)

        # Verify the chain of calls
        mock_write_stream.format.assert_called_once_with("delta")
        mock_write_stream.format.return_value.option.assert_called_once_with(
            "checkpointLocation", checkpoint_path
        )
        mock_write_stream.format.return_value.option.return_value.outputMode.assert_called_once_with(
            "Append"
        )
        mock_write_stream.format.return_value.option.return_value.outputMode.return_value.trigger.assert_called_once_with(
            availableNow=True
        )
        mock_write_stream.format.return_value.option.return_value.outputMode.return_value.trigger.return_value.toTable.assert_called_once_with(
            table_path
        )
        assert result is not None

    def test_write_to_delta_table_append_mode(self):
        """Test writing to delta table with explicit append mode"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        checkpoint_path = "/checkpoint/path"
        table_path = "catalog.schema.table"

        write_to_delta_table(
            mock_df,
            checkpoint_path,
            table_path,
            output_mode=OutputMode.APPEND
        )

        mock_write_stream.format.return_value.option.return_value.outputMode.assert_called_once_with(
            "Append"
        )

    def test_write_to_delta_table_complete_mode(self):
        """Test writing to delta table with complete mode"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        checkpoint_path = "/checkpoint/path"
        table_path = "catalog.schema.table"

        write_to_delta_table(
            mock_df,
            checkpoint_path,
            table_path,
            output_mode=OutputMode.COMPLETE
        )

        mock_write_stream.format.return_value.option.return_value.outputMode.assert_called_once_with(
            "Complete"
        )

    def test_write_to_delta_table_checkpoint_location(self):
        """Test that checkpoint location is set correctly"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        checkpoint_path = "abfss://container@storage.dfs.core.windows.net/checkpoints/"
        table_path = "table"

        write_to_delta_table(mock_df, checkpoint_path, table_path)

        mock_write_stream.format.return_value.option.assert_called_once_with(
            "checkpointLocation", checkpoint_path
        )

    def test_write_to_delta_table_uses_delta_format(self):
        """Test that delta format is used"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        write_to_delta_table(mock_df, "/checkpoint", "table")

        mock_write_stream.format.assert_called_once_with("delta")

    def test_write_to_delta_table_uses_available_now_trigger(self):
        """Test that availableNow trigger is used"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        write_to_delta_table(mock_df, "/checkpoint", "table")

        mock_write_stream.format.return_value.option.return_value.outputMode.return_value.trigger.assert_called_once_with(
            availableNow=True
        )

    def test_write_to_delta_table_table_path(self):
        """Test different table path formats"""
        mock_df = MagicMock()
        mock_write_stream = MagicMock()
        mock_df.writeStream = mock_write_stream

        table_path = "my_catalog.my_schema.my_table"

        write_to_delta_table(mock_df, "/checkpoint", table_path)

        mock_write_stream.format.return_value.option.return_value.outputMode.return_value.trigger.return_value.toTable.assert_called_once_with(
            table_path
        )

    def test_write_to_delta_table_returns_query(self):
        """Test that function returns the streaming query object"""
        mock_df = MagicMock()
        mock_query = MagicMock()
        mock_df.writeStream.format.return_value.option.return_value.outputMode.return_value.trigger.return_value.toTable.return_value = mock_query

        result = write_to_delta_table(mock_df, "/checkpoint", "table")

        assert result == mock_query


class TestOutputMode:
    """Test OutputMode enum"""

    def test_output_mode_append_value(self):
        """Test APPEND mode value"""
        assert OutputMode.APPEND.value == "Append"

    def test_output_mode_complete_value(self):
        """Test COMPLETE mode value"""
        assert OutputMode.COMPLETE.value == "Complete"

    def test_output_mode_members(self):
        """Test that enum has exactly two members"""
        members = [e.name for e in OutputMode]
        assert set(members) == {"APPEND", "COMPLETE"}

    def test_output_mode_case_sensitive(self):
        """Test that mode values match Spark's case-sensitive requirements"""
        # Spark requires "Append" not "append" and "Complete" not "complete"
        assert OutputMode.APPEND.value[0].isupper()
        assert OutputMode.COMPLETE.value[0].isupper()

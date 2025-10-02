import pytest
from unittest.mock import MagicMock
from libs.io.eventhub import (
    _create_eventhub_kafka_base_config_plain,
    create_eventhub_kafka_read_config_plain,
    create_eventhub_kafka_write_config_plain,
    create_eventhub_kafka_read_stream,
    KafkaStartingOffsets
)


class TestCreateEventhubKafkaBaseConfigPlain:
    """Test _create_eventhub_kafka_base_config_plain function"""

    def test_create_base_config_default_port(self):
        """Test base config creation with default port"""
        namespace = "my-namespace.servicebus.windows.net"
        topic = "my-topic"
        connection_string = "Endpoint=sb://test.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=test123"

        result = _create_eventhub_kafka_base_config_plain(namespace, topic, connection_string)

        assert result["kafka.bootstrap.servers"] == "my-namespace.servicebus.windows.net:9093"
        assert result["kafka.security.protocol"] == "SASL_SSL"
        assert result["kafka.sasl.mechanism"] == "PLAIN"
        assert 'username="$ConnectionString"' in result["kafka.sasl.jaas.config"]
        assert f'password="{connection_string}"' in result["kafka.sasl.jaas.config"]
        assert "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule" in result["kafka.sasl.jaas.config"]

    def test_create_base_config_custom_port(self):
        """Test base config creation with custom port"""
        namespace = "my-namespace.servicebus.windows.net"
        topic = "my-topic"
        connection_string = "test-connection-string"
        port = 9092

        result = _create_eventhub_kafka_base_config_plain(namespace, topic, connection_string, port=port)

        assert result["kafka.bootstrap.servers"] == "my-namespace.servicebus.windows.net:9092"

    def test_create_base_config_structure(self):
        """Test that base config contains all required keys"""
        result = _create_eventhub_kafka_base_config_plain(
            "namespace",
            "topic",
            "connection_string"
        )

        expected_keys = {
            "kafka.bootstrap.servers",
            "kafka.sasl.jaas.config",
            "kafka.security.protocol",
            "kafka.sasl.mechanism"
        }
        assert set(result.keys()) == expected_keys


class TestCreateEventhubKafkaReadConfigPlain:
    """Test create_eventhub_kafka_read_config_plain function"""

    def test_create_read_config_default_offsets(self):
        """Test read config with default starting offsets"""
        namespace = "my-namespace.servicebus.windows.net"
        topic = "my-topic"
        connection_string = "test-connection-string"

        result = create_eventhub_kafka_read_config_plain(namespace, topic, connection_string)

        assert result["subscribe"] == topic
        assert result["startingOffsets"] == "earliest"
        assert result["kafka.bootstrap.servers"] == "my-namespace.servicebus.windows.net:9093"

    def test_create_read_config_latest_offsets(self):
        """Test read config with latest starting offsets"""
        namespace = "my-namespace.servicebus.windows.net"
        topic = "my-topic"
        connection_string = "test-connection-string"

        result = create_eventhub_kafka_read_config_plain(
            namespace,
            topic,
            connection_string,
            starting_offsets=KafkaStartingOffsets.LATEST
        )

        assert result["startingOffsets"] == "latest"

    def test_create_read_config_earliest_offsets(self):
        """Test read config with earliest starting offsets"""
        namespace = "my-namespace.servicebus.windows.net"
        topic = "my-topic"
        connection_string = "test-connection-string"

        result = create_eventhub_kafka_read_config_plain(
            namespace,
            topic,
            connection_string,
            starting_offsets=KafkaStartingOffsets.EARLIEST
        )

        assert result["startingOffsets"] == "earliest"

    def test_create_read_config_custom_port(self):
        """Test read config with custom port"""
        result = create_eventhub_kafka_read_config_plain(
            "namespace",
            "topic",
            "connection_string",
            port=9092
        )

        assert result["kafka.bootstrap.servers"] == "namespace:9092"

    def test_create_read_config_contains_base_config(self):
        """Test that read config includes all base config keys"""
        result = create_eventhub_kafka_read_config_plain(
            "namespace",
            "topic",
            "connection_string"
        )

        base_keys = {
            "kafka.bootstrap.servers",
            "kafka.sasl.jaas.config",
            "kafka.security.protocol",
            "kafka.sasl.mechanism"
        }
        assert base_keys.issubset(set(result.keys()))

    def test_create_read_config_contains_read_specific_keys(self):
        """Test that read config includes read-specific keys"""
        result = create_eventhub_kafka_read_config_plain(
            "namespace",
            "topic",
            "connection_string"
        )

        read_keys = {"subscribe", "startingOffsets"}
        assert read_keys.issubset(set(result.keys()))


class TestCreateEventhubKafkaWriteConfigPlain:
    """Test create_eventhub_kafka_write_config_plain function"""

    def test_create_write_config_default_port(self):
        """Test write config with default port"""
        namespace = "my-namespace.servicebus.windows.net"
        topic = "my-topic"
        connection_string = "test-connection-string"

        result = create_eventhub_kafka_write_config_plain(namespace, topic, connection_string)

        assert result["topic"] == topic
        assert result["kafka.bootstrap.servers"] == "my-namespace.servicebus.windows.net:9093"

    def test_create_write_config_custom_port(self):
        """Test write config with custom port"""
        result = create_eventhub_kafka_write_config_plain(
            "namespace",
            "topic",
            "connection_string",
            port=9092
        )

        assert result["kafka.bootstrap.servers"] == "namespace:9092"

    def test_create_write_config_contains_base_config(self):
        """Test that write config includes all base config keys"""
        result = create_eventhub_kafka_write_config_plain(
            "namespace",
            "topic",
            "connection_string"
        )

        base_keys = {
            "kafka.bootstrap.servers",
            "kafka.sasl.jaas.config",
            "kafka.security.protocol",
            "kafka.sasl.mechanism"
        }
        assert base_keys.issubset(set(result.keys()))

    def test_create_write_config_contains_write_specific_keys(self):
        """Test that write config includes write-specific keys"""
        result = create_eventhub_kafka_write_config_plain(
            "namespace",
            "topic",
            "connection_string"
        )

        assert "topic" in result.keys()
        # Write config should not have read-specific keys
        assert "subscribe" not in result.keys()
        assert "startingOffsets" not in result.keys()


class TestCreateEventhubKafkaReadStream:
    """Test create_eventhub_kafka_read_stream function"""

    def test_create_read_stream(self):
        """Test creating Kafka read stream"""
        mock_spark = MagicMock()
        mock_stream_reader = MagicMock()
        mock_spark.readStream = mock_stream_reader

        config = {
            "kafka.bootstrap.servers": "test-namespace:9093",
            "kafka.sasl.jaas.config": "test-jaas",
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN",
            "subscribe": "test-topic",
            "startingOffsets": "earliest"
        }

        result = create_eventhub_kafka_read_stream(mock_spark, config)

        mock_stream_reader.format.assert_called_once_with("kafka")
        mock_stream_reader.format.return_value.options.assert_called_once_with(**config)
        mock_stream_reader.format.return_value.options.return_value.load.assert_called_once()
        assert result is not None

    def test_create_read_stream_returns_dataframe(self):
        """Test that function returns the loaded streaming DataFrame"""
        mock_spark = MagicMock()
        mock_df = MagicMock()
        mock_spark.readStream.format.return_value.options.return_value.load.return_value = mock_df

        config = {
            "kafka.bootstrap.servers": "test:9093",
            "subscribe": "test-topic"
        }

        result = create_eventhub_kafka_read_stream(mock_spark, config)

        assert result == mock_df

    def test_create_read_stream_with_minimal_config(self):
        """Test creating read stream with minimal config"""
        mock_spark = MagicMock()

        config = {
            "kafka.bootstrap.servers": "test:9093",
            "subscribe": "topic"
        }

        create_eventhub_kafka_read_stream(mock_spark, config)

        mock_spark.readStream.format.assert_called_once_with("kafka")
        mock_spark.readStream.format.return_value.options.assert_called_once_with(**config)


class TestKafkaStartingOffsets:
    """Test KafkaStartingOffsets enum"""

    def test_kafka_starting_offsets_latest(self):
        """Test LATEST offset value"""
        assert KafkaStartingOffsets.LATEST.value == "latest"

    def test_kafka_starting_offsets_earliest(self):
        """Test EARLIEST offset value"""
        assert KafkaStartingOffsets.EARLIEST.value == "earliest"

    def test_kafka_starting_offsets_members(self):
        """Test that enum has exactly two members"""
        members = [e.name for e in KafkaStartingOffsets]
        assert set(members) == {"LATEST", "EARLIEST"}

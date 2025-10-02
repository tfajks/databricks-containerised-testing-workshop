from typing import TypedDict, Optional
from pyspark.sql import SparkSession
import enum

KafkaConfigurationOptionsPlainBase = TypedDict("KafkaConfigurationOptions", {
    "kafka.bootstrap.servers":str,
    "kafka.sasl.jaas.config": str,
    "kafka.security.protocol": str,
    "kafka.sasl.mechanism": str
})

class KafkaStartingOffsets(enum.Enum):
    LATEST = "latest"
    EARLIEST = "earliest"

class KafkaConfigurationReadOptionsPlain(KafkaConfigurationOptionsPlainBase):
    subscribe: str
    startingOffsets: Optional[str]

class KafkaConfigurationWriteOptionsPlain(KafkaConfigurationOptionsPlainBase):
    topic: str

def _create_eventhub_kafka_base_config_plain(namespace: str, topic: str, connection_string: str, port: int = 9093) -> KafkaConfigurationOptionsPlainBase:
    """
    Create a base Kafka configuration dictionary for connecting to Azure Event Hubs using SASL/PLAIN.

    Args:
        namespace (str): The Event Hubs namespace.
        topic (str): The Event Hubs topic name.
        connection_string (str): The Event Hubs connection string.
        port (int, optional): The port for Event Hubs Kafka endpoint. Defaults to 9093.

    Returns:
        KafkaConfigurationOptionsPlainBase: Dictionary of Kafka configuration options.
    """
    
    sasl_config = f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{connection_string}";'

    kafka_options = {
            "kafka.bootstrap.servers": f"{namespace}:{port}",
            "kafka.sasl.jaas.config": sasl_config,
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN"
    }

    return kafka_options

def create_eventhub_kafka_read_config_plain(namespace: str, topic: str, connection_string: str, port: int = 9093, starting_offsets=KafkaStartingOffsets.EARLIEST) -> KafkaConfigurationReadOptionsPlain:

    """
    Create a Kafka configuration dictionary for reading from Azure Event Hubs using SASL/PLAIN.

    Args:
        namespace (str): The Event Hubs namespace.
        topic (str): The Event Hubs topic name.
        connection_string (str): The Event Hubs connection string.
        port (int, optional): The port for Event Hubs Kafka endpoint. Defaults to 9093.
        starting_offsets (KafkaStartingOffsets, optional): The starting offset for reading messages. Defaults to KafkaStartingOffsets.EARLIEST.

    Returns:
        KafkaConfigurationReadOptionsPlain: Dictionary of Kafka configuration options for reading.
    """
    kafka_options = _create_eventhub_kafka_base_config_plain(namespace, topic, connection_string, port)
    kafka_options["subscribe"] = topic
    kafka_options["startingOffsets"] = starting_offsets.value

    return kafka_options

def create_eventhub_kafka_write_config_plain(namespace: str, topic: str, connection_string: str, port: int = 9093) -> KafkaConfigurationWriteOptionsPlain:
    """
    Create a Kafka configuration dictionary for writing to Azure Event Hubs using SASL/PLAIN.

    Args:
        namespace (str): The Event Hubs namespace.
        topic (str): The Event Hubs topic name.
        connection_string (str): The Event Hubs connection string.
        port (int, optional): The port for Event Hubs Kafka endpoint. Defaults to 9093.

    Returns:
        KafkaConfigurationWriteOptionsPlain: Dictionary of Kafka configuration options for writing.
    """
    kafka_options = _create_eventhub_kafka_base_config_plain(namespace, topic, connection_string, port)
    kafka_options["topic"] = topic

    return kafka_options

def create_eventhub_kafka_read_stream(spark: SparkSession, config: KafkaConfigurationReadOptionsPlain):
    
    df = spark.readStream.format("kafka").options(**config).load()
    return df

import pytest
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType
from libs.schemas import EVENTHUB_ORDERS_SCHEMA


class TestSchemas:
    """Test schema definitions"""

    def test_eventhub_orders_schema_structure(self):
        """Test that EVENTHUB_ORDERS_SCHEMA has correct structure"""
        assert isinstance(EVENTHUB_ORDERS_SCHEMA, StructType)
        assert len(EVENTHUB_ORDERS_SCHEMA.fields) == 5

    def test_eventhub_orders_schema_field_names(self):
        """Test that EVENTHUB_ORDERS_SCHEMA has correct field names"""
        expected_names = ["order_id", "customer_id", "order_ts", "amount", "currency"]
        actual_names = EVENTHUB_ORDERS_SCHEMA.names
        assert actual_names == expected_names

    @pytest.mark.parametrize("field_name,expected_type,expected_nullable", [
        ("order_id", StringType, True),
        ("customer_id", StringType, True),
        ("order_ts", TimestampType, True),
        ("amount", DoubleType, True),
        ("currency", StringType, True),
    ])
    def test_eventhub_orders_schema_field_types(self, field_name, expected_type, expected_nullable):
        """Test that each field has correct type and nullable property"""
        field = EVENTHUB_ORDERS_SCHEMA[field_name]
        assert isinstance(field.dataType, expected_type)
        assert field.nullable == expected_nullable

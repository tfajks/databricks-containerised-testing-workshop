# Event Hub Namespace - container for Event Hub instances that provides a Kafka endpoint.
# Standard SKU is required for Kafka protocol support (port 9093).
# Capacity represents throughput units: each unit provides 1 MB/s ingress, 2 MB/s egress.
resource "azurerm_eventhub_namespace" "databricks_eventhub_namespace" {
  name                = var.eventhub_namespace_name
  resource_group_name = azurerm_resource_group.databricks_resource_group.name
  location            = azurerm_resource_group.databricks_resource_group.location
  sku                 = "Standard" # Required for Kafka protocol support
  capacity            = 1          # Throughput units (1-20 for Standard)

  tags = var.tags
}

# Event Hub Instance - a streaming endpoint within the namespace.
# Partitions enable parallel processing: more partitions = higher throughput but more consumers needed.
# Each partition maintains order but events across partitions may be out of order.
resource "azurerm_eventhub" "databricks_eventhub" {
  name              = var.eventhub_name
  namespace_id      = azurerm_eventhub_namespace.databricks_eventhub_namespace.id
  partition_count   = var.eventhub_partition_count
  message_retention = 1 # Days to retain messages (1-7 for Standard SKU)
}

// TODO maybe not needed as we can generate custom messages in the UI
# Grant Databricks Access Connector permission to send data to Event Hub.
# This allows Databricks clusters to write events using the managed identity (passwordless auth).
# The "Azure Event Hubs Data Sender" role provides send-only access at the namespace level.
resource "azurerm_role_assignment" "databricks_eventhub_sender" {
  scope                = azurerm_eventhub_namespace.databricks_eventhub_namespace.id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = azurerm_databricks_access_connector.db_access_connector.identity[0].principal_id
}

# Grant Databricks Access Connector permission to receive data from Event Hub.
# This allows Databricks clusters to read events using the managed identity.
# The "Azure Event Hubs Data Receiver" role provides receive-only access at the namespace level.
resource "azurerm_role_assignment" "databricks_eventhub_receiver" {
  scope                = azurerm_eventhub_namespace.databricks_eventhub_namespace.id
  role_definition_name = "Azure Event Hubs Data Receiver"
  principal_id         = azurerm_databricks_access_connector.db_access_connector.identity[0].principal_id
}

# Store Event Hub connection string in Key Vault for secure access from Databricks notebooks.
# The connection string includes the namespace endpoint and shared access key for Kafka authentication.
# Databricks can retrieve this via: dbutils.secrets.get(scope="key_vault-secret-scope", key="eventhub-connection-string")
resource "azurerm_key_vault_secret" "eventhub_connection_string" {
  name         = "eventhub-connection-string"
  value        = azurerm_eventhub_namespace.databricks_eventhub_namespace.default_primary_connection_string
  key_vault_id = azurerm_key_vault.databricks_key_vault.id

  depends_on = [azurerm_eventhub_namespace.databricks_eventhub_namespace]
}

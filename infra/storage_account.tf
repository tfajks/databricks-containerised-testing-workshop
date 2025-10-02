
# Creates an Azure Storage Account - this is like a cloud-based file system where you store
# your data files (CSV, JSON, Parquet, etc.). Databricks will read data from here for processing.
# is_hns_enabled=true enables Data Lake Storage Gen2 features for big data analytics.
resource "azurerm_storage_account" "databricks_storage_account" {
  name                     = var.source_storage_account_name
  resource_group_name      = azurerm_resource_group.databricks_resource_group.name
  location                 = var.location
  account_tier             = var.source_storage_account_tier             # "Standard" or "Premium"
  account_replication_type = var.source_storage_account_replication_type # "LRS" = Local Redundancy

  is_hns_enabled = true # Enables hierarchical namespace (Data Lake Gen2 features)

  tags = var.tags
}


# Creates a storage container within the storage account - think of this as a folder
# or bucket where you organize your data files. All your datasets will live in this container.
resource "azurerm_storage_container" "databricks_storage_container" {
  name               = var.source_storage_account_container_name
  storage_account_id = azurerm_storage_account.databricks_storage_account.id
}

resource "azurerm_storage_container" "databricks_checkpoint_container" {
  name               = var.checkpoint_storage_account_container_name
  storage_account_id = azurerm_storage_account.databricks_storage_account.id
}

# Grants the Databricks access connector permission to read/write data in the storage account.
# "Storage Blob Data Contributor" allows full access to blobs and containers.
# This role assignment connects the access connector's managed identity to the storage account.
resource "azurerm_role_assignment" "storage_blob_contrib" {
  scope                = azurerm_storage_account.databricks_storage_account.id
  role_definition_name = "Storage Blob Data Contributor"

  principal_id = azurerm_databricks_access_connector.db_access_connector.identity[0].principal_id
}

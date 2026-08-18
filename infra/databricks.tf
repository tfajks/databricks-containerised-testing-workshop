# Creates the main Databricks workspace - this is the primary interface where data engineers
# write and execute code. Think of it as a cloud-based IDE + compute environment for data processing.
# The "premium" SKU includes advanced features like role-based access control and VNet integration.
resource "azurerm_databricks_workspace" "dbw" {
  name                        = var.databricks_workspace_name
  resource_group_name         = azurerm_resource_group.databricks_resource_group.name
  location                    = azurerm_resource_group.databricks_resource_group.location
  sku                         = "premium"
  managed_resource_group_name = "${var.resource_group_name}-dbw"

  tags = var.tags
}

# Creates an Access Connector - this is like a security bridge that allows Databricks
# to securely access Azure storage accounts without storing credentials.
# The SystemAssigned identity creates an Azure managed identity automatically.
resource "azurerm_databricks_access_connector" "db_access_connector" {
  name                = var.databricks_access_connector_name
  resource_group_name = azurerm_resource_group.databricks_resource_group.name
  location            = azurerm_resource_group.databricks_resource_group.location

  identity {
    type = "SystemAssigned"
  }

  tags = var.tags

  depends_on = [azurerm_databricks_workspace.dbw]
}


# Retrieves information about the Databricks Unity Catalog metastore in this region.
# A metastore is like a database catalog that tracks all your data tables, their schemas,
# and access permissions across your organization's Databricks workspaces.
# NOTE: Commented - requires account-level auth. Deploy manually after workspace creation.
# data "databricks_metastore" "this" {
#   provider = databricks.account
#   region   = var.location
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }

# Creates a storage credential that tells Databricks how to authenticate with Azure storage.
# Instead of using passwords or keys, this uses the managed identity from the access connector
# for secure, passwordless authentication. This credential gets registered in Unity Catalog.
# NOTE: Commented - depends on metastore datasource. Deploy manually after workspace creation.
# resource "databricks_storage_credential" "external_managed_identity_credential" {
#   provider = databricks.account
#   name     = "external_managed_identity_credential"
#   azure_managed_identity {
#     access_connector_id = azurerm_databricks_access_connector.db_access_connector.id
#   }
#   comment      = "Managed by TF"
#   metastore_id = data.databricks_metastore.this.id
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }


# Creates an "External Location" - this registers a specific Azure storage path with Databricks
# so users can easily reference it in their code. The ABFSS URL is Azure's format for accessing
# Data Lake Storage. Think of this as creating a bookmark to a cloud storage folder.
# NOTE: Commented - depends on storage credential. Deploy manually after workspace creation.
# resource "databricks_external_location" "databricks_source_location" {
#   provider = databricks.workspace
#   name     = "databricks_source_location"
#   url = format("abfss://%s@%s.dfs.core.windows.net",
#     azurerm_storage_container.databricks_storage_container.name,
#   azurerm_storage_account.databricks_storage_account.name)
#   credential_name = databricks_storage_credential.external_managed_identity_credential.id
#   fallback        = true
#   read_only = true
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }
# 
# resource "databricks_external_location" "databricks_checkpoints_location" {
#   provider = databricks.workspace
#   name     = "databricks_checkpoints_location"
#   url = format("abfss://%s@%s.dfs.core.windows.net",
#     azurerm_storage_container.databricks_checkpoint_container.name,
#   azurerm_storage_account.databricks_storage_account.name)
#   credential_name = databricks_storage_credential.external_managed_identity_credential.id
#   fallback        = true
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }


# Creates a secret scope that connects Databricks to Azure Key Vault.
# This allows Databricks notebooks to securely access secrets (like API keys, passwords)
# stored in Key Vault without hardcoding them in code. Users can reference secrets like:
# dbutils.secrets.get(scope="key_vault-secret-scope", key="my-secret")
# NOTE: Commented - requires workspace provider auth. Deploy manually after workspace creation.
# resource "databricks_secret_scope" "key_vault_secret_scope" {
#   provider     = databricks.workspace
#   name         = "key_vault-secret-scope"
#   backend_type = "AZURE_KEYVAULT"
#   keyvault_metadata {
#     resource_id = azurerm_key_vault.databricks_key_vault.id
#     dns_name    = azurerm_key_vault.databricks_key_vault.vault_uri
#   }
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }
# 
# # Grants permissions on the external location for data access
# resource "databricks_grants" "source_grant" {
#   provider          = databricks.workspace
#   external_location = databricks_external_location.databricks_source_location.id
#   grant {
#     principal  = "account users"
#     privileges = ["CREATE_EXTERNAL_TABLE", "READ_FILES", "WRITE_FILES"]
#   }
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }
# 
# resource "databricks_grants" "checkpoints_grant" {
#   provider          = databricks.workspace
#   external_location = databricks_external_location.databricks_checkpoints_location.id
#   grant {
#     principal  = "account users"
#     privileges = ["CREATE_EXTERNAL_TABLE", "READ_FILES", "WRITE_FILES"]
#   }
#   depends_on = [
#     azurerm_databricks_workspace.dbw
#   ]
# }

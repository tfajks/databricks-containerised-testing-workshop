# Retrieves information about the current Azure client (you) - gets your tenant ID,
# subscription ID, and object ID. This is needed to grant yourself access to the Key Vault.
data "azurerm_client_config" "current" {}

# Creates an Azure Key Vault - a secure storage service for secrets, keys, and certificates.
# Think of it as a secure vault where you store API keys, passwords, connection strings, etc.
# instead of hardcoding them in your applications. Databricks can access these secrets securely.
resource "azurerm_key_vault" "databricks_key_vault" {
  name                        = var.key_vault_name
  location                    = azurerm_resource_group.databricks_resource_group.location
  resource_group_name         = azurerm_resource_group.databricks_resource_group.name
  enabled_for_disk_encryption = true
  tenant_id                   = data.azurerm_client_config.current.tenant_id
  soft_delete_retention_days  = 7    # How long deleted secrets are kept (7 days minimum)
  purge_protection_enabled    = false # Set to true in production to prevent permanent deletion

  sku_name = "standard"  # Basic tier, "premium" tier includes hardware security modules
}

# Grants access permissions to the Key Vault for the current user (you).
# Without this, even though you created the Key Vault, you wouldn't be able to add/read secrets.
# The permissions allow you to Delete, Get (read), List (see all secrets), and Set (create/update) secrets.
resource "azurerm_key_vault_access_policy" "this" {
  key_vault_id       = azurerm_key_vault.databricks_key_vault.id
  tenant_id          = data.azurerm_client_config.current.tenant_id
  object_id          = data.azurerm_client_config.current.object_id
  secret_permissions = ["Delete", "Get", "List", "Set"]
}


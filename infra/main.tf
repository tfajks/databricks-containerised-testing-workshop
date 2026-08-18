# Terraform configuration block - specifies which provider plugins to use.
# Providers are like drivers that let Terraform communicate with different cloud services.
# Version pinning (=4.45.1) ensures consistent deployments across different environments.
terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "=4.45.1"
    }
    databricks = {
      source = "databricks/databricks"
    }
  }
}

# Databricks "account" provider - manages organization-level resources like metastores
# and storage credentials. Uses the global Databricks account API endpoint.
# PAT auth provides account-level access needed for Unity Catalog operations.
provider "databricks" {
  alias      = "account"
  host       = "https://accounts.azuredatabricks.net"
  account_id = var.databricks_account_id
  token      = var.databricks_account_pat
}


# Databricks "workspace" provider - manages workspace-specific resources like notebooks,
# clusters, and secret scopes. Points to your specific Databricks workspace after it's created.
# This provider can only be used after the workspace exists (notice it references dbw.workspace_url).
provider "databricks" {
  alias                       = "workspace"
  auth_type                   = "azure-cli"
  host                        = azurerm_databricks_workspace.dbw.workspace_url
  azure_workspace_resource_id = azurerm_databricks_workspace.dbw.id
}

# Azure Resource Manager provider - handles all Azure resources like storage accounts,
# key vaults, and resource groups. The empty features{} block uses default settings.
# subscription_id specifies which Azure subscription to deploy resources into.
provider "azurerm" {
  features {}
  subscription_id = var.azure_subscription_id
}

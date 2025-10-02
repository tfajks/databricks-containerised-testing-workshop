# Creates an Azure Resource Group - think of this as a logical container that holds
# related resources for your project. All resources in this group can be managed together,
# share the same lifecycle, and are billed together. It's like a folder for your cloud resources.
resource "azurerm_resource_group" "databricks_resource_group" {
  name     = var.resource_group_name
  location = var.location
}

# Input variables - these are like function parameters that make your Terraform configuration
# flexible and reusable. You can set these values in terraform.tfvars or pass them via command line.
# Variables without defaults are required, while those with defaults are optional.

variable "resource_group_name" {
  description = "The resource group name"
}

variable "location" {
  description = "The location"
}

variable "databricks_account_id" {
  description = "The databricks account id from https://accounts.azuredatabricks.net"
}

variable "databricks_account_pat" {
  description = "Databricks personal access token for account-level authentication"
  sensitive   = true
}

variable "azure_subscription_id" {
  description = "The subscription id under which to create the resources in"
}

variable "databricks_workspace_name" {
  description = "The databricks workspace name"
}

variable "source_storage_account_name" {
  description = "The name of the source storage account"
}

variable "key_vault_name" {
  description = "The key vault name"
}

# Variables with default values - these are optional to override

variable "source_storage_account_replication_type" {
  description = "The storage account replication type"
  default     = "LRS" # Locally Redundant Storage - cheapest option, data replicated 3x within same datacenter
}

variable "source_storage_account_tier" {
  description = "The storage account tier"
  default     = "Standard" # Standard performance tier, "Premium" offers higher IOPS for demanding workloads
}

variable "source_storage_account_container_name" {
  description = "The source storage account container name"
  default     = "source"
}

variable "checkpoint_storage_account_container_name" {
  description = "The checkpoint storage account container name"
  default     = "checkpoints"
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default = {
    environment = "dev"       # Helps identify which environment (dev/staging/prod) resources belong to
    owner       = "terraform" # Identifies how the resource was created for governance
  }
}

variable "databricks_access_connector_name" {
  description = "The databricks access connector name"
  default     = "db-access-connector"
}

variable "eventhub_namespace_name" {
  description = "The Event Hub namespace name"
}

variable "eventhub_name" {
  description = "The Event Hub instance name"
  default     = "databricks-events"
}

variable "eventhub_partition_count" {
  description = "Number of partitions for the Event Hub"
  default     = 4
}

# Practical Testing in Databricks: A Software Engineer’s Data Engineering Journey

This repository is supplementary material for the talk given during https://www.meetup.com/devday-uk/events/310986461

## Example problem statement:

The example pipeline processes two input sources, customer updates with csvs from autoloader, and customer orders coming in through the kafka endpoint of eventhub. These are processed and validated through a silver layer to build a gold "Daily Revenue" table, which contains daily revenue partitioned by day, and country.

![Pipeline](docs_resources/pipeline.png)

## Infra setup

For the purposes of this demonstration, we're using Azure. You can sign up for a trial account here: https://azure.microsoft.com/en-us/pricing/purchase-options/azure-account

![Infra](docs_resources/infra.svg)

We can create our resources with terraform. The following variables are mandatory to set.

### Variable Values

| Variable | Value | Notes |
|----------|-------|-------|
| `resource_group_name` | `rg-tomasz.fajks-2620` | Retrieved from Azure Portal |
| `location` | `swedencentral` | Retrieved from Azure Portal |
| `azure_subscription_id` | `7d58f12e-4495-4c51-ae9f-ef649088f77e` | Retrieved from Azure Portal |
| `databricks_account_id` | `7474645788469521` | From workspace URL `o=7474645788469521` |
| `databricks_workspace_name` | `databricks-workspace` | Create in Azure Portal or use placeholder |
| `source_storage_account_name` | `storagetomaszfajks` | Create in Azure Portal or use placeholder |
| `key_vault_name` | `kvtomaszfajks` | Create in Azure Portal or use placeholder |

### Terraform Variable Definitions

```hcl
variable "resource_group_name" {
  description = "The resource group name"
  default     = "rg-tomasz.fajks-2620"
}

variable "location" {
  description = "The location"
  default     = "swedencentral"
}

variable "databricks_account_id" {
  description = "The databricks account id from https://accounts.azuredatabricks.net"
  default     = "7474645788469521"
}

variable "azure_subscription_id" {
  description = "The subscription id under which to create the resources in"
  default     = "7d58f12e-4495-4c51-ae9f-ef649088f77e"
}

variable "databricks_workspace_name" {
  description = "The databricks workspace name"
  default     = "databricks-workspace"
}

variable "source_storage_account_name" {
  description = "The name of the source storage account"
  default     = "storagetomaszfajks"
}

variable "key_vault_name" {
  description = "The key vault name"
  default     = "kvtomaszfajks"
}
```
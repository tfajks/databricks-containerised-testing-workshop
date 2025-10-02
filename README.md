# Practical Testing in Databricks: A Software Engineer’s Data Engineering Journey

This repository is supplementary material for the talk given during https://www.meetup.com/devday-uk/events/310986461

## Example problem statement:

The example pipeline processes two input sources, customer updates with csvs from autoloader, and customer orders coming in through the kafka endpoint of eventhub. These are processed and validated through a silver layer to build a gold "Daily Revenue" table, which contains daily revenue partitioned by day, and country.

![Pipeline](docs_resources/pipeline.png)

## Infra setup

For the purposes of this demonstration, we're using Azure. You can sign up for a trial account here: https://azure.microsoft.com/en-us/pricing/purchase-options/azure-account

![Infra](docs_resources/infra.svg)

We can create our resources with terraform. The following variables are mandatory to set:

```
variable "resource_group_name" {
  description = "The resource group name"
}

variable "location" {
  description = "The location"
}

variable "databricks_account_id" {
  description = "The databricks account id from https://accounts.azuredatabricks.net"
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
```
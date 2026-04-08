# main.tf
# Terraform IaC — Azure Data Integration Infrastructure
# Provisions: Resource Group, ADF, Synapse, SQL DB, Cosmos DB, Service Bus
# Author: Sanket Gapat

terraform {
  required_version = ">= 1.5"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
  }
  backend "azurerm" {
    resource_group_name  = "rg-tfstate"
    storage_account_name = "satfstatesanket"
    container_name       = "tfstate"
    key                  = "azure-data-integration.tfstate"
  }
}

provider "azurerm" {
  features {}
}

# ── Variables ─────────────────────────────────────────────────────────────────
variable "location"    { default = "East US" }
variable "environment" { default = "prod" }
variable "prefix"      { default = "sanket" }

locals {
  rg_name     = "rg-${var.prefix}-data-integration"
  common_tags = {
    project     = "azure-data-integration"
    environment = var.environment
    owner       = "sanket-gapat"
  }
}

# ── Resource Group ─────────────────────────────────────────────────────────────
resource "azurerm_resource_group" "main" {
  name     = local.rg_name
  location = var.location
  tags     = local.common_tags
}

# ── Azure Data Factory ─────────────────────────────────────────────────────────
resource "azurerm_data_factory" "main" {
  name                = "adf-${var.prefix}-integration"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  identity { type = "SystemAssigned" }
  tags = local.common_tags
}

# ── Azure Synapse Analytics ────────────────────────────────────────────────────
resource "azurerm_storage_account" "synapse_dls" {
  name                     = "sadls${var.prefix}synapse"
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  is_hns_enabled           = true
  tags                     = local.common_tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "synapse_fs" {
  name               = "synapsefs"
  storage_account_id = azurerm_storage_account.synapse_dls.id
}

resource "azurerm_synapse_workspace" "main" {
  name                                 = "synapse-${var.prefix}-workspace"
  resource_group_name                  = azurerm_resource_group.main.name
  location                             = azurerm_resource_group.main.location
  storage_data_lake_gen2_filesystem_id = azurerm_storage_data_lake_gen2_filesystem.synapse_fs.id
  sql_administrator_login              = "sqladminuser"
  sql_administrator_login_password     = var.synapse_sql_password
  identity { type = "SystemAssigned" }
  tags = local.common_tags
}

# ── Azure SQL DB ───────────────────────────────────────────────────────────────
resource "azurerm_mssql_server" "main" {
  name                         = "sql-${var.prefix}-integration"
  resource_group_name          = azurerm_resource_group.main.name
  location                     = azurerm_resource_group.main.location
  version                      = "12.0"
  administrator_login          = "sqladmin"
  administrator_login_password = var.sql_admin_password
  tags                         = local.common_tags
}

resource "azurerm_mssql_database" "main" {
  name      = "IntegrationDB"
  server_id = azurerm_mssql_server.main.id
  sku_name  = "S2"
  tags      = local.common_tags
}

# ── Cosmos DB ──────────────────────────────────────────────────────────────────
resource "azurerm_cosmosdb_account" "main" {
  name                = "cosmos-${var.prefix}-integration"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  offer_type          = "Standard"
  kind                = "GlobalDocumentDB"

  consistency_policy {
    consistency_level       = "Session"
    max_interval_in_seconds = 5
    max_staleness_prefix    = 100
  }

  geo_location {
    location          = azurerm_resource_group.main.location
    failover_priority = 0
  }

  tags = local.common_tags
}

resource "azurerm_cosmosdb_sql_database" "events" {
  name                = "EventsDB"
  resource_group_name = azurerm_resource_group.main.name
  account_name        = azurerm_cosmosdb_account.main.name
}

resource "azurerm_cosmosdb_sql_container" "raw_events" {
  name                = "RawEvents"
  resource_group_name = azurerm_resource_group.main.name
  account_name        = azurerm_cosmosdb_account.main.name
  database_name       = azurerm_cosmosdb_sql_database.events.name
  partition_key_path  = "/partitionKey"

  indexing_policy {
    indexing_mode = "consistent"
    included_path { path = "/*" }
    excluded_path { path = "/payload/*" }
  }
}

# ── Service Bus ────────────────────────────────────────────────────────────────
resource "azurerm_servicebus_namespace" "main" {
  name                = "sb-${var.prefix}-integration"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"
  tags                = local.common_tags
}

resource "azurerm_servicebus_queue" "events" {
  name         = "events-queue"
  namespace_id = azurerm_servicebus_namespace.main.id
  dead_lettering_on_message_expiration = true
  max_delivery_count                   = 3
}

# ── Outputs ────────────────────────────────────────────────────────────────────
output "adf_id"              { value = azurerm_data_factory.main.id }
output "synapse_workspace_id"{ value = azurerm_synapse_workspace.main.id }
output "cosmosdb_endpoint"   { value = azurerm_cosmosdb_account.main.endpoint }
output "servicebus_namespace"{ value = azurerm_servicebus_namespace.main.name }

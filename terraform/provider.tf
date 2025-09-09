locals {
  tags = {
  managed_by = "terraform"
  environment = var.environment
  owner     = "digital"
  type      = "databricks"
}
}


terraform {
  required_version = ">= 1.4.0"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "1.48.3"
    }

    azurerm = {
      source  = "hashicorp/azurerm"
      version = "3.21.0"
    }

    tfe = {
      source  = "hashicorp/tfe"
      version = "~> 0.44.0"
    }

    random = {
      source  = "hashicorp/random"
      version = "3.5.1"
    }

    azurecaf = {
      source  = "aztfmod/azurecaf"
      version = "1.2.24"
    }
  }
}

provider "azuread" {}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
  client_id       = var.client_id
  client_secret   = var.client_secret
  tenant_id       = var.tenant_id
}

provider "databricks" {
  host                        = var.DATABRICKS_WORKSPACE_URL
#  azure_workspace_resource_id = data.tfe_outputs.app-backend.values.spoke_databricks_workspace_id
  azure_client_id             = var.client_id
  azure_client_secret         = var.client_secret
  azure_tenant_id             = var.tenant_id
}

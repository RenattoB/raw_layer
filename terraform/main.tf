data "databricks_cluster" "cluster_confluent" {
  cluster_name            = "CLUSTER-CONFLUENT"
}
data "databricks_cluster" "cluster_multiworker" {
  cluster_name            = "CLUSTER-MULTIWORKER"
}
data "databricks_cluster" "single_node" {
  cluster_name            = "CLUSTER-PREVENTA"
  count = var.environment != "prd" ? 1 : 0
}
data "databricks_cluster" "multinode_engines" {
  cluster_name = "MULTINODE-ENGINES"
}
data "databricks_cluster" "node_region" {
  for_each = toset(local.filtered_regions)
  cluster_name            = "NODE-REGION-${each.key}"
}

data "databricks_cluster" "cluster_ingestion" {
  cluster_name = "CLUSTER-INGESTION"
  count = var.environment == "prd" ? 1 : 0
}

terraform {
  required_version = ">= 1.0"
  backend "azurerm" {}
}
locals {
  default_python_libraries = [
    # "git+https://${var.github_path}@github.com/pycolines.git@core-v0.1",
    # "git+https://${var.github_path}@github.com/qapybara.git@core-v0.1",
    "git+https://${var.github_path}@github.com/pycoritas.git@v0.1"
  ]
}
locals {
  countries_dot_engines = {
    for pair in setproduct(var.common.countries, var.common.engines) :
      "${pair[0]}.${pair[1]}" => {
        country = pair[0]
        engine  = pair[1]
      }
  }
}
locals {
  count = var.environment == "prd" ? 1 : 0   #  # Mapa de países a clusters
  country_to_cluster_map = var.environment == "prd" ? merge( 
    { for country in var.common.region_cluster["gt"] : country => data.databricks_cluster.node_region["gt"].cluster_id }, 
    { for country in var.common.region_cluster["cas"] : country => data.databricks_cluster.node_region["cas"].cluster_id }, 
    { for country in var.common.region_cluster["sa"] : country => data.databricks_cluster.node_region["sa"].cluster_id } 
  ) : {}
  country_to_integrations_max_map = var.environment == "prd" ? merge( 
    { for country in var.common.region_cluster["gt"] : country => var.common.region_cluster_integrations_max["gt"] }, 
    { for country in var.common.region_cluster["cas"] : country => var.common.region_cluster_integrations_max["cas"] }, 
    { for country in var.common.region_cluster["sa"] : country => var.common.region_cluster_integrations_max["sa"] }, 
  ) : {}
}

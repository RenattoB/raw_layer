# --------------------------
# Common variables
# --------------------------
variable common {
  type        = any
  description = "common parameters"
}

variable "environment" {
  description = "Environment"
  type        = string
}

##########################
#   AZURE PARAMS         #
##########################
variable "client_id" {
  type        = string
  description = "Azure service principal client id"
}

variable "client_secret" {
  type        = string
  description = "Azure service principal client secret"
}

variable "tenant_id" {
  type        = string
  description = "Azure tenant id"
}

variable "mongo_url" {
  description = "URL to Mongo"
  type        = string
}
variable "DATABRICKS_WORKSPACE_URL" {
  type        = string
  description = "Databricks workspace URL"
  sensitive   = true
}
variable "webhook_notifications_id" {
  type        = string
  description = "Webhook id"
}

#################### Github credentials
variable "github_access_token" {
  type        = string
  description = "Github PAT to Databricks access"
}
variable "github_username" {
  type        = string
  description = "Github username to Databricks access"
}
variable "github_path" {
  type        = string
  description = "Github PAT to Databricks access"
}
variable "git_source_branch" {
  type        = string
  description = "Git repository branch"
}

#################### ETLs

variable "etl_bronze_promotion_sap_ecc" {
  type        = any
  description = "Data domain name"
}
variable "etl_bronze_promotion_sap_s4hana" {
  type        = any
  description = "Data domain name"
}
variable "etl_bronze_integration" {
  type        = any
  description = "Data domain name"
}
variable "etl_mongo_sync_unified" {
  type        = any
  description = "Parameters for ETL_MONGO_SYNC_UNIFIED"
}
variable "etl_couchbase_sync_unified" {
  type        = any
  description = "Parameters for ETL_COUCHBASE_SYNC_UNIFIED"
}

#################################
# ETL - PROCESS SCHEMA NORMALIZER  #
#################################
variable "etl_schema_normalizer" {
  type        = any
  description = "Ingesta de tablas de bronze hacia silver"

}

# Schedules (hourly / daily / …).
# Cada clave del map genera un job (ETL_MONGO_SYNC_UNIFIED_<key>).
variable "mongo_sync_schedules" {
  description = "Quartz cron + patrón de YAML que debe procesar el ETL Mongo Sync Unified"
  type = map(object({
    cron      = string   # expresión Quartz
    yml_glob  = string   # patrón relativo dentro de conf/parameters/mongo_sync/
    frequency = string   # etiqueta que el notebook usará (hourly, daily…)
  }))
  # Los valores los encontraras en default.auto.tfvars
}
variable "couchbase_sync_schedules" {
  description = "Quartz cron + patrón de YAML que debe procesar el ETL Mongo Sync Unified"
  type = map(object({
    cron      = string   # expresión Quartz
    yml_glob  = string   # patrón relativo dentro de conf/parameters/mongo_sync/
    frequency = string   # etiqueta que el notebook usará (hourly, daily…)
  }))
}
locals {
  # Filtrar regiones si el entorno es producción
  filtered_regions = var.environment == "prd" ? flatten([for region, countries in var.common.region_cluster : region]) : []
}
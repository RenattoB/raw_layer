  resource "databricks_job" "ETL_BRONZE_INTEGRATION_ENGINES_PER_COUNTRY" {
  for_each = local.countries_dot_engines
  name = "ETL_BRONZE_INTEGRATION_ENGINE_${upper(each.value.engine)}_${upper(each.value.country)}"
  email_notifications {
    on_failure = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }
  queue {
    enabled = true
  }
  max_concurrent_runs = var.environment == "prd" ? local.country_to_integrations_max_map[each.value.country] : 2 # arbitrary number
  health {
    rules {
        metric = "RUN_DURATION_SECONDS"
        op = "GREATER_THAN"
        value = 1200
    }
  }
  dynamic "webhook_notifications" {
    for_each = var.environment == "prd" ? [1] : []
    content {
      on_failure {
        id = var.webhook_notifications_id
      }
      on_duration_warning_threshold_exceeded {
        id = var.webhook_notifications_id
      }
    }
  }
  git_source {
    url      = var.common.git.source_url
    provider = var.common.git.source_provider
    branch   = var.git_source_branch
  }

  task {
    task_key = var.etl_bronze_integration.tasks._01_bronze.integration.name
    existing_cluster_id = var.environment == "prd" ? local.country_to_cluster_map[each.value.country] : element(data.databricks_cluster.multinode_engines[*].id,0)
    notebook_task {
      notebook_path = var.etl_bronze_integration.tasks._01_bronze.integration.notebook
      source = var.etl_bronze_integration.source
      base_parameters = {
        env = var.environment,
        mongo_uri = var.mongo_url,
        country_cd = each.value.country
      }
    }
    timeout_seconds = 3600
    dynamic "library" {
      for_each = local.default_python_libraries
      content {
        pypi {
          package = library.value
        }
      }
    }
  }

  tags = {
    use_case        = var.common.tags.use_case
    business_impact = var.common.tags.business_impact
    etl_type        = var.common.tags.etl_type
    schedule        = var.common.tags.schedule
    compute         = "compute-regional"
    source          = var.common.tags.source
    environment     = var.environment
  }
}

resource "databricks_permissions" "etl_bronze_integration_engines_per_country_job_permission" {
  for_each = local.countries_dot_engines
  job_id = databricks_job.ETL_BRONZE_INTEGRATION_ENGINES_PER_COUNTRY[each.key].id

  access_control {
    group_name       = "users"
    permission_level = "CAN_MANAGE_RUN"
  }
}

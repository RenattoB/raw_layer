resource "databricks_job" "ETL_BRONZE_INTEGRATION_MASTERS" {
  for_each = toset(var.common.masters)
  name = "ETL_BRONZE_INTEGRATION_MASTER_${upper(each.key)}"
  email_notifications {
    on_failure = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }
  queue {
    enabled = true
  }
  max_concurrent_runs = 20 # arbitrary number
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
    existing_cluster_id = element(data.databricks_cluster.cluster_multiworker[*].id,0)
    notebook_task {
      notebook_path = var.etl_bronze_integration.tasks._01_bronze.integration.notebook
      source = var.etl_bronze_integration.source
      base_parameters = {
        env = var.environment,
        mongo_uri = var.mongo_url,
        country_cd = "core"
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
    compute         = var.common.tags.compute
    source          = var.common.tags.source
    environment     = var.environment
  }
}

resource "databricks_permissions" "etl_bronze_integration_masters_job_permission" {
  for_each = toset(var.common.masters)
  job_id = databricks_job.ETL_BRONZE_INTEGRATION_MASTERS[each.key].id

  access_control {
    group_name       = "users"
    permission_level = "CAN_MANAGE_RUN"
  }
}

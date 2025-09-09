# ---------------------
#   COMMON (JOB PARAMS)
# ---------------------
common = {
  task = {
    max_retries               = 1
    min_retry_interval_millis = 120000
  }
  libs = {
    azure_identity        = "azure-identity==1.12.0"
    msgraph_core          = "msgraph-core==0.2.2"
    pymongo               = "pymongo==4.3.3"
    mongo_spark_connector = "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1"
    pymsteams             = "pymsteams==0.2.2"
    azure_storage         = "azure-storage-blob"
    pycountry             = "pycountry"
    crealytics_lib        = "com.crealytics:spark-excel_2.12:3.2.1_0.17.1"
    couchbase_spark_connector = "com.couchbase.client:spark-connector_2.12:3.5.2"
    couchbase             = "couchbase==4.4" 
  }
  new_libs = {
    azure_identity        = "azure-identity==1.15.0"
    msgraph_core          = "msgraph-core==0.2.2"
    pymongo               = "pymongo==4.7.0"
    mongo_spark_connector = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"
    pymsteams             = "pymsteams==0.2.2"
    azure_storage         = "azure-storage-blob"
    pycountry             = "pycountry"
    crealytics_lib        = "com.crealytics:spark-excel_2.12:3.2.1_0.17.1"
    geopandas             = "geopandas==0.14.4"
    pandas                = "pandas==1.5.3"
    kafka_sql             = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    pydantic              = "pydantic==2.9.2"
    couchbase_spark_connector = "com.couchbase.client:spark-connector_2.12:3.5.2"
    couchbase             = "couchbase==4.4" 

  }
  schedules = [
    "hourly",
    "daily"
  ]
  git = {
    source_url      = "https://github.com/bronze-data-integration.git"
    source_provider = "gitHubEnterprise"
  }
  tags = {
    business_impact = "critical"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    use_case        = "transversal"
    compute         = "compute-XL"
    source          = "bronze-data-integration"
  }
  notification = {
    name     = "send_notification"
    notebook = "src/utils/notification_task"
    source   = "GIT"
  }
  countries = [
    "gt",
    "sv",
    "ec",
    "pe",
    "ni",
    "hn",
    "pr",
    "jm"
  ]

  engines = [
    "portfolio",
    "price",
    "bonus_discount"
  ]

  masters = [
    "client",
    "material"
  ]
  region_cluster = {
    "gt" = ["gt"]
    "cas" = ["sv", "hn", "ni", "pr", "jm"]
    "sa" = ["ec", "pe"]
  }
  region_cluster_integrations_max = {
    "gt" = 7
    "cas" = 2
    "sa" = 4
  }
}

etl_bronze_promotion_sap_ecc = {
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_BRONZE_PROMOTION_SAP_ECC"
  }
  tasks = {
    _01_bronze = {
      promotion = {
        name = "_01_bronze_promotion",
        notebook = "src/tasks/_01_bronze/promotion"
      }
    }
  }
  source = "GIT"
}

etl_bronze_promotion_sap_s4hana = {
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_BRONZE_PROMOTION_SAP_S4HANA"
  }
  tasks = {
    _01_bronze = {
      promotion = {
        name = "_01_bronze_inlet",
        notebook = "src/tasks/_01_bronze/inlet"
      }
    }
  }
  tags = {
    data_domain = "bronze_inlet"
    flow_type   = "ETL"
  }
  source = "GIT"
}

etl_bronze_integration = {
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
  }
  tasks = {
    _01_bronze = {
      integration = {
        name = "_01_bronze_integration",
        notebook = "src/tasks/_01_bronze/integration"
      }
    }
  }
  source = "GIT"
}
# -------------------------------------------
#   ETL – Mongo Sync Unified  (GENÉRICO)
# -------------------------------------------
etl_mongo_sync_unified = {
  job_parameters = {
    "job_id"        = "{{job_id}}"
    "parent_run_id" = "{{parent_run_id}}"
    "workflow_name" = "ETL_MONGO_SYNC_UNIFIED"
  }

  tasks = {
    sync_mongo_to_datalake = {
      name     = "sync_mongo_to_datalake"
      notebook = "src/tasks/mongo_sync/sync_mongo_to_datalake"
    }
  }
  tags = {
    business_impact = "high"
    etl_type = "ingestion"
    compute = "compute-XL"
    data_domain = "bronze_inlet"
    flow_type   = "ETL"
  }
  source = "GIT"
}

# -------------------------------------------
#   ETL – Couchbase Sync Unified  (GENÉRICO)
# -------------------------------------------
etl_couchbase_sync_unified = {
  job_parameters = {
    "job_id"        = "{{job_id}}"
    "parent_run_id" = "{{parent_run_id}}"
    "workflow_name" = "ETL_MONGO_SYNC_UNIFIED"
  }

  tasks = {
    sync_couchbase_to_datalake = {
      name     = "sync_couchbase_to_datalake"
      notebook = "src/tasks/couchbase_sync/sync_couchbase_to_datalake"
    }
  }
  tags = {
    business_impact = "high"
    etl_type = "ingestion"
    compute = "compute-XL"
    data_domain = "bronze_inlet"
    flow_type   = "ETL"
  }
  source = "GIT"
}

# -------------------------------
#   Schedules para el Mongo Sync
# -------------------------------
mongo_sync_schedules = {
  hourly = {
    cron      = "0 40 * * * ?"   # cada hora
    yml_glob  = "**/*.yml"
    frequency = "hourly"
  }
  daily = {
    cron      = "0 0 23 * * ?"       # 23:00 GT todos los días
    yml_glob  = "**/*.yml"
    frequency = "daily"
  }
  quarter_hourly = {
    cron      = "0 0/15 * * * ?"       # Cada 15 min
    yml_glob  = "**/*.yml"
    frequency = "quarter_hourly"
  }
}

# -------------------------------
#   Schedules para el Couchbase Sync
# -------------------------------
couchbase_sync_schedules = {
  hourly = {
    cron      = "0 40 20 * * ?"   # cada hora - AJUSTAR cuando se necesite un sync hourly
    yml_glob  = "**/*.yml"
    frequency = "hourly"
  }
  daily = {
    cron      = "0 0 23 * * ?"       # 23:00 GT todos los días
    yml_glob  = "**/*.yml"
    frequency = "daily"
  }
}


# -------------------------------
# ETL - SCHEMA NORMALIZER
# -------------------------------
etl_schema_normalizer = {
  job_schedules = "0 0 5 * * ?",
  job_timezone = "America/Guatemala"

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_schema_normalizer"
  }
  tasks = {
    bronze_to_silver_table_normalizer = {
      name     = "bronze_to_silver_normalizer",
      notebook = "src/tasks/_01_bronze/schema_normalizer"
    }
  }

  tags = {
    use_case        = "transversal"
    business_impact = "low"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-S"
  }

  source = "GIT"
}
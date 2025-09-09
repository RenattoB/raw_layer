# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install  git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------

import logging
import datetime as dt
import pytz

from functools import partial, reduce

from omegaconf import OmegaConf as oc
import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.utils.tz import get_current_date_str
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import (
    resolve_multi_region_obj_name,
    resolve_full_table_path
)
from src.utils.partitioning import retrieve_partitioning_functions
from src.utils.hooks import retrieve_hook_function
from src.project import task_init

log = logging.getLogger(__name__)

spark, dbutils, conf, docs = task_init()

BRONZE_CATALOG = conf.bronze_catalog
TARGET_BRONZE_CATALOG = oc.select(
    conf.params,
    "target_bronze_catalog",
    default=f"bronze_{conf.env}",
)
INTEGRATION_SCHEMA = conf.bronze_integration_schema
SOURCE_TABLE_NAME = conf.source_table_name
PAIS_CD = conf.country_cd
SOURCE_TABLE_CONF = conf.sap_integration[SOURCE_TABLE_NAME]

PARTITIONING_FUNCTIONS = retrieve_partitioning_functions()

PARTITIONING_CONF = oc.select(
    SOURCE_TABLE_CONF,
    "partition",
    default=None
)

FULL_LOAD_FLAG = oc.select(
    conf.params,
    "full_load",
    default=None,
)

HOOKS = oc.select(
    SOURCE_TABLE_CONF,
    "hooks",
    default=None,
)

EXECUTION_DATE = (
    get_current_date_str() 
    if PAIS_CD != 'core' 
    else dt.datetime.now(tz=pytz.timezone(
        pytz.country_timezones['gt'][0],
    ))
)

if PARTITIONING_CONF:
    assert PARTITIONING_CONF.type in PARTITIONING_FUNCTIONS, \
        f"No partitioning function called {PARTITIONING_CONF.type} available in pycoritas"
    partitioning_function = PARTITIONING_FUNCTIONS[PARTITIONING_CONF.type]
    partitioning_params = PARTITIONING_CONF.params
    target_partition = oc.select(
        partitioning_params,
        "partition",
        default=None,
    )

# COMMAND ----------

def process_source(
    source_label: str,
):

    source_base_table_name = f"{BRONZE_CATALOG}.{source_label}.{SOURCE_TABLE_NAME}"
    source_full_table_name = (
        resolve_multi_region_obj_name(source_base_table_name)
        if PAIS_CD != 'core'
        else source_base_table_name
    )

    # integrating according to conf  
    if FULL_LOAD_FLAG or not PARTITIONING_CONF:
        source_df = spark.read.table(source_full_table_name)
    else:
        source_df = partitioning_function(
            source_full_table_name,
            **partitioning_params,
        )

    return source_df.select(
        "*",
        F.lit(source_label).alias("fuente_cd"),
        F.lit(EXECUTION_DATE).alias("execution_date_dt"),
    )

# COMMAND ----------

sources_to_process = {
    source_label: source_info
    for
    source_label, source_info
    in SOURCE_TABLE_CONF.countries[PAIS_CD].sources.items()
    if source_info.get('enabled')
}

processed_sources = [
    process_source(source_label)
    for source_label, _
    in sources_to_process.items()
]

integrated_df = reduce(
    partial(
        DataFrame.unionByName,
        allowMissingColumns=True,
    ),
    processed_sources,
)

if HOOKS:
    for hook_label, hook_props in HOOKS.items():
        hook_function = retrieve_hook_function(
            hook_label,
            hook_props
        )
        integrated_df = hook_function(
            integrated_df,
            table_name=SOURCE_TABLE_NAME,
        )

if (
    integrated_df.isEmpty()
    and 
    (
        (
            not FULL_LOAD_FLAG
            and PARTITIONING_CONF 
            and target_partition
        ) 
        or len(list(integrated_df.columns)) == 0
    )
):
    # we exit without writing anything to integration layer
    # whenever there is no data 
    # sys.exit()
    dbutils.notebook.exit(f"No records were found for table {SOURCE_TABLE_NAME}")

# COMMAND ----------

df_writer = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
)
    
# if partition exists
if PARTITIONING_CONF and target_partition:
    df_writer = (
        df_writer
        .partitionBy(*str(target_partition).split(","))
    )
    
if not FULL_LOAD_FLAG and PARTITIONING_CONF and target_partition:
    df_writer = (
        df_writer
        .option("mergeSchema", "true")
        .option("partitionOverwriteMode", "dynamic")
    )
else:
    df_writer = (
        df_writer
        .option("overwriteSchema", "true")
    )

# COMMAND ----------

base_table_name = f"{TARGET_BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.{SOURCE_TABLE_NAME}"
full_table_name  = (
    resolve_multi_region_obj_name(base_table_name)
    if PAIS_CD != 'core' # to be added in pycoritas
    else base_table_name
)
full_table_path = resolve_full_table_path(full_table_name)
write_to_datalake(
    integrated_df,
    df_writer,
    full_table_name=full_table_name,
    full_table_path=full_table_path,
    retention_days=7,
)

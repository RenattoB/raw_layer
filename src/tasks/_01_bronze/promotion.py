# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------
"""Data promotion (Raw layer -> Bronze layer)."""

# COMMAND ----------
import json
import traceback as tb

from functools import partial
from pathlib import Path
from delta.exceptions import ConcurrentAppendException, MetadataChangedException
from omegaconf import OmegaConf as oc
from pycolines.core.utils.pyspark import (
    DataFrameWriterPlaceholder,
    rename_columns
)
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path

from src.project import task_init


spark, _, conf, docs = task_init()
BRONZE_CATALOG = conf.bronze_catalog
MAX_RETRIES = conf.etl.bronze_promotion.max_retries

# COMMAND ----------


filepath = f"{conf.dls.dls_uri}{Path(conf.folder_path) / conf.filename}"
df = (
    spark
    .read
    .format("parquet")
    .option("spark.databricks.io.cache.enabled","false")
    .load(filepath)
)

if oc.select(
    conf.params,
    "rename_cols",
    default=None,
):
    renaming_subset = json.loads(str(conf.rename_cols))
    df = df.transform(
        partial(
            rename_columns,
            subset=renaming_subset,
        )
    )
    
# COMMAND ----------

db_name = BRONZE_CATALOG
schema_name = conf.schema_name
table_name = conf.table_name
full_table_name = f"{db_name}.{schema_name}.{table_name}"
full_table_path = resolve_full_table_path(full_table_name)

df_to_persist = docs.apply_databricks_table_metadata(
    df, 
    full_table_name,
    must_exist=False,
)

df_writer = (
    DataFrameWriterPlaceholder()
    .mode("overwrite")
)
    
# if partition_cols exists
if oc.select(
    conf.params,
    "partition_cols",
    default=None,
):
    df_writer = (
        df_writer
        .option("mergeSchema", "true")
        .partitionBy(*str(conf.partition_cols).split(","))
        .option("partitionOverwriteMode", "dynamic")
    )
else:
    df_writer = (
        df_writer
        .option("overwriteSchema", "true")
    )

for edx in range(MAX_RETRIES+1): # if MAX_RETRIES = 1, then edx {0,1}
    try:
        write_to_datalake(
            df_to_persist,
            df_writer,
            full_table_name=full_table_name,
            full_table_path=full_table_path,
            retention_days=7,
        )
        break
    except (ConcurrentAppendException, MetadataChangedException) as e:
        print(tb.format_exc())
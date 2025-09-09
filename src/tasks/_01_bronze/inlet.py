# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------
"""Data promotion (Raw layer -> Bronze layer)."""

# COMMAND ----------
import json
import traceback as tb

import pyspark.sql.functions as F
import pyspark.sql.types as T

from functools import partial
from pathlib import Path

from delta.exceptions import ConcurrentAppendException, MetadataChangedException
from omegaconf import OmegaConf as oc

from pycolines.core.utils.pyspark import (
    DataFrameWriterPlaceholder,
    rename_columns as ps_rename_columns
)
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path

from src.utils.pyspark import apply_additional_columns
from src.utils.strings import replace_only_n_times

from src.project import task_init

spark, dbutils, conf, docs = task_init()
BRONZE_CATALOG = conf.bronze_catalog
# no support for dot notation prior pycoritas
SOURCE_DLS_URI = replace_only_n_times(
    oc.select(
        conf.params,
        "source_dls_uri",
        default=conf.etl.bronze_inlet.source_dls_uri
    ),
    "\\",
    n=1,
)
SOURCE_FORMAT = oc.select(
    conf.params,
    "source_format",
    default=conf.etl.bronze_inlet.source_format
)
SOURCE_FILTERS = oc.select(
    conf.params,
    "source_filters",
    # careful to not merge this with conf.country_cd
    # unless intended
    default=None, 
)

EXECUTION_DATE = oc.select(
    conf.params,
    "execution_date",
    default=None,
)

FECHA_INGESTA = oc.select(
    conf.params,
    "fecha_ingesta",
    default=None,
)

LATEST_PARTITION = oc.select(
    conf.params,
    "latest_partition",
    default=None,
)

RENAME_COLUMNS = oc.select(
    conf.params,
    "rename_cols",
    default=None,
)

MAX_RETRIES = conf.etl.bronze_inlet.max_retries
PARTITION_COL_IDENTIFIER = '=*'

CORE_TABLE_NAME = (
    str(conf.table_name)
    if conf.country_cd == 'core'
    else str(conf.table_name)[:-3]
)
ADDITIONAL_COLUMNS = oc.select(
    conf.params,
    f"{conf.schema_name}.additional_columns.{CORE_TABLE_NAME}",
    default=None,
)
# retrive schema info
SCHEMA_STRUCT_INFO = oc.select(
    conf.params,
    f"{conf.schema_name}.schema.{CORE_TABLE_NAME}",
    default=None,
)

# COMMAND ----------
filename = (
    conf.filename 
    if conf.filename in '\"\"' or not (conf.filename == "*" and SOURCE_FORMAT=="delta") 
    else ''
)
filepath = f"{SOURCE_DLS_URI}{Path(conf.folder_path) / filename}"




dataframe_reader_placeholder = spark.read
dataframe_reader_placeholder = dataframe_reader_placeholder.format(SOURCE_FORMAT)

if SCHEMA_STRUCT_INFO:
    dataframe_reader_placeholder = dataframe_reader_placeholder.schema(
        T.StructType.fromJson({
            "fields": oc.to_container(
                SCHEMA_STRUCT_INFO, 
                resolve=True
            ),
            "type": "struct",
        })
    )

# default options
dataframe_reader_placeholder = dataframe_reader_placeholder.option("spark.databricks.io.cache.enabled","false")

# most recent info
# if partitioned, we want last partition
# we infer partitioned table with '=*' at 
# the end of our filepath
source_partition = {}
if LATEST_PARTITION:
    assert filepath.endswith(PARTITION_COL_IDENTIFIER), \
        f"""
        Current filepath {filepath} does not include 
        the specified PARTITION_COL_IDENTIFIER {PARTITION_COL_IDENTIFIER}
        """
    # partitioned
    source_partition_col = filepath.split("/")[-1].replace(PARTITION_COL_IDENTIFIER,'')
    filepath = max([
        x[0] 
        for x 
        in dbutils.fs.ls('/'.join(filepath.split('/')[:-1])) 
        if f'{source_partition_col}=' in x[0]
    ])
    source_partition_val = filepath.split("/")[-2].split(f'{source_partition_col}=')[-1]
    source_partition = {
        "col":source_partition_col,
        "val":source_partition_val,
    }

df = dataframe_reader_placeholder.load(filepath)

if source_partition:
    df = df.withColumn(
        source_partition["col"],
        F.lit(source_partition["val"]),
    )

if EXECUTION_DATE:
    df = df.withColumn(
        conf.etl.bronze_inlet.execution_date_col,
        F.lit(conf.execution_date)
    )

if FECHA_INGESTA:
    df = df.withColumn(
        conf.etl.bronze_inlet.fecha_ingesta_col,
        F.lit(conf.fecha_ingesta)
    )

if ADDITIONAL_COLUMNS:
    df = apply_additional_columns(
        df,
        ADDITIONAL_COLUMNS,
        oc.select(
            conf.params,
            "overwrite_columns",
            default=True,
        )
    )


if SOURCE_FILTERS:
    # basic filtering structuring into a valid
    # spark sql string
    filter_list = str(SOURCE_FILTERS).split(",")
    filters = []
    for filter in filter_list:
        filter_kw = filter.strip().split(" ")
        # this should look like `a like 'b'`
        filters.append(f"{filter_kw[0]} {filter_kw[1]} '{filter_kw[2]}'")

    query_str = " and ".join(filters)
    df = df.where(query_str)

if RENAME_COLUMNS:
    renaming_subset = json.loads(str(RENAME_COLUMNS))
    df = df.transform(
        partial(
            ps_rename_columns,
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

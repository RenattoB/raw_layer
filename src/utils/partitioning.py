import inspect
import logging
from datetime import datetime
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from delta.tables import DeltaTable
from pycolines.core.databricks.utils import get_spark
from pycolines.core.utils.catalogs import get_current_conf

import pycoritas.utils.pyspark as pycoritas_utils_pyspark
from pycoritas.orchestration.databricks import resolve_full_table_path


N_VERSION_BACKWARDS_LIMIT = 10
DELTA_VERSION_JSON_PATH_TEMPLATE = '{full_table_path}/_delta_log/{version:020d}.json'
DELTA_LOG_VERSION_COL = "delta_log_version"

def latest_by_partition(
    df: DataFrame, 
    filter: str,
    partition: str, 
    drop_filter: bool = True
) -> DataFrame:
    """
    Filteres a dataframe by a str field considering that some fields may not have
    data available for the max global date, and partitions it accordingly to obtain
    data for all possible values in the partition

    Params:
    -------
        df: A pyspark DataFrame
        filter: Column name that contains strings to use as a filter
        partition: Column(s) name(s) to use as partition (Usually a global identifier or grouper)
                   Separate multiple column names by using a comma
    """
    partition_cols = [
        partition_col.strip() 
        for partition_col 
        in partition.split(",")
    ]
    df = df.join(
        df.groupBy(*partition_cols).agg(F.max(filter).alias(filter)),
        on=partition_cols+[ filter]
    )

    if drop_filter:
        df = df.drop(filter)

    return df

def latest_by_cdc(
    full_table_name: str,
    partition: list[str],
    n_versions_backwards: int = 3,
    drop_filter=True,
):
    DELTA_LOG_VERSION_QUERY = "delta_log_version_query"
    full_table_path = resolve_full_table_path(
        full_table_name,
        get_current_conf().dls.data.storage_account + (
            "0prd" 
            if (
                full_table_name.split(".")[0].endswith("_prd") 
                and get_current_conf().env != 'prd'
            )
            else ""
        )
    )

    delta_history = (
        DeltaTable.forName(get_spark(), full_table_name).history()
        .filter(F.expr("operation not like '%VACUUM%'"))
        .groupby(F.substring("timestamp",0,10).alias("dt"))
        .agg(F.max("version").alias("version"))
        .orderBy(F.desc("dt"))
        .limit(N_VERSION_BACKWARDS_LIMIT)
    ).collect()

    df = get_spark().read.table(full_table_name)

    modified_partitions_logs = []
    for v in delta_history[0:n_versions_backwards-1]:
        delta_log_df = get_spark().read.json(
            DELTA_VERSION_JSON_PATH_TEMPLATE.format(
                full_table_path=full_table_path,
                version=v.version
            )
        )
        
        if "add" not in delta_log_df.columns:
            continue
        print(f"Considering delta version {v.version}")
        modified_partitions_logs.append(
            delta_log_df
            .filter("add is not null")
            .select(
                "add.partitionValues",
                F.lit(v.version).alias(DELTA_LOG_VERSION_COL),
            )
        )

    if len(modified_partitions_logs) == 0: 
        # empty DataFrame
        return ( 
            get_spark()
            .createDataFrame([],schema=df.schema)
            .withColumn(
                DELTA_LOG_VERSION_COL,
                F.lit(None).cast("int")
            )
        )

    modified_partitions_values = (
        reduce(
            DataFrame.unionByName,
            modified_partitions_logs,
        )
        .groupby("partitionValues")
        .agg(
            F.max(DELTA_LOG_VERSION_COL).alias(DELTA_LOG_VERSION_COL)
        )
        .collect()
    )

    modified_partitions = [
        {
            DELTA_LOG_VERSION_QUERY:" AND ".join([
                f"({k} = '{v}')" 
                for k,v 
                in partition_values["partitionValues"].asDict().items()
                if k != DELTA_LOG_VERSION_COL
            ]),
            DELTA_LOG_VERSION_COL:partition_values[DELTA_LOG_VERSION_COL] 
        }
        for partition_values 
        in modified_partitions_values
    ]

    modified_partitions_df = reduce(
        DataFrame.unionByName,
        [
            (
                df
                .filter(partition_info[DELTA_LOG_VERSION_QUERY])
                .withColumn(
                    DELTA_LOG_VERSION_COL, 
                    F.lit(partition_info[DELTA_LOG_VERSION_COL])
                )
            )
            for partition_info 
            in modified_partitions
        ]
    )

    return latest_by_partition(
        modified_partitions_df,
        DELTA_LOG_VERSION_COL,
        partition,
        drop_filter,
    )

def retrieve_partitioning_functions():
    return {
        k:v
        for 
        k,v 
        in dict(
            **dict(inspect.getmembers(pycoritas_utils_pyspark)),
            # **dict(inspect.getmembers(integration_utils_partitioning)),
            **{"latest_by_cdc":latest_by_cdc}, # until I come up when something else
        ).items()
        if k.startswith("latest_by")
    }
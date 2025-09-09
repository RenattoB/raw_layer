from omegaconf import OmegaConf as oc

import pyspark.sql.functions as F
import pyspark.sql.window as W

from pycolines.core.databricks.utils import get_spark

from pyspark.sql import DataFrame

PRIORITY_PREFIX="__TO_PRIORITIZE_AND_DISCARD__"
PRIORITY_ROW_COL="__ROW_PRIORITY__"


def by_priority(
    df : DataFrame,
    # table_name: str, # not needed
    priority: dict[str,str],
    subset: list[str]=None,
    ascending: bool=True,
    **kwargs,
) -> DataFrame:
    '''
    Generic function to remove duplicates by
    defining a prior priority between values of
    the same columns.

    Should work amongst multiple columns
    as long as defined order is not altered
    between .yml files and execution times.

    Parameters:
    df (DataFrame): data to prioritize
    priority (dict[str,str]): should contain columns
        and values priority .
    
        e.g.
        priority:
            fuente_cd: <- col to be prioritized
                sap_ecc:2 
                sap_s4hana:1 <- most important value as it carries '1'
    
    subset(list[str]): Subset list to discard duplicates.
    ascending(bool): Whether to interpret ascending 
        or descending said priority.

    Returns:
    prioritized_df (DataFrame): Prioritized and cleaned data.
    '''
    spark = get_spark()
    prioritized_df = df

    for priority_col_name, priority_cols in priority.items():
        # transforming priorities
        # into dataframe readable
        # structure

        priority_flat = [
            {
                priority_col_name:priority_col_priority,
                f"{PRIORITY_PREFIX}{priority_col_name}": priority_col_val
            }
            for priority_col_val, priority_col_priority in priority_cols.items()
        ] # omegaconf order sensitive

        # creating priority dataframe
        priority_df = spark.createDataFrame(
            priority_flat,
            [priority_col_name, f"{PRIORITY_PREFIX}{priority_col_name}"]
        )

        # asigning priority to each row
        prioritized_df = prioritized_df.join(
            priority_df,
            on=priority_col_name,
            how="left"
        )

    # window partition columns should be initial columns
    # which are not used in previous joins
    # or a pre-defined subset in .yml
    window_partition_cols = (
        subset
        if subset
        else
        [c for c in list(df.columns) if c not in priority]
    )

    # this Window will
    # 1.- Partition data and allow us to detect duplicates
    # 2.- Rank said duplicates according to our defined
    #     priorities
    sorting_window = (
        W.Window.partitionBy(window_partition_cols)
        .orderBy(*[
            F.col(f"{PRIORITY_PREFIX}{priority_col_name}").desc() 
            if not ascending
            else F.col(f"{PRIORITY_PREFIX}{priority_col_name}")
            for priority_col_name
            in list(priority.keys())
        ])
    )

    # executing prioritization and
    # cleaning up left over columns
    # from prior joins and
    # the F.rank() itself

    cleaned_prioritized_df = (
        prioritized_df
        .select(
            "*",
            F.rank().over(sorting_window).alias(PRIORITY_ROW_COL)
        )
        .filter(f"{PRIORITY_ROW_COL} == 1")
        .drop(PRIORITY_ROW_COL)
        .drop(*[
            f"{PRIORITY_PREFIX}{priority_col_name}" 
            for priority_col_name 
            in list(priority.keys())
        ])
    )

    # returning cleaned data
    return cleaned_prioritized_df

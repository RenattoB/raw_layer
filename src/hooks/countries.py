from functools import reduce
from omegaconf import OmegaConf as oc

import pyspark.sql.functions as F
import pyspark.sql.types as T # ??

from pycolines.core.utils.catalogs import get_current_conf
from pycolines.core.databricks.utils import get_spark

from pyspark.sql import DataFrame

JOIN_PREFIX="__TO_JOIN_AND_DISCARD__"
TAG_COLUMN =f"integration_country_cd"

def retrieve_sources_by_country(
    countries: dict,
) -> dict:
    return {
        country_cd:source_cd
        for country_cd, country_props in countries.items()   # for loop 
            for source_cd, source_props in country_props.sources.items() # for loop
                if (
                    source_props['enabled']     # condition   
                    and country_cd != 'core'
                )
    }

def add_country(
    df: DataFrame,
    col: str,
    column_to_join: str,
    query: str,
    sources_by_country: dict,
) -> DataFrame:
    
    spark = get_spark()
    tag_df = spark.sql(query).distinct()

    df = df.withColumn(column_to_join,F.col(col)).join(
        tag_df,
        on=column_to_join,
        how="left"
    )

    df = reduce(
        DataFrame.unionByName,
        [
            df.filter(F.expr(f"""
                    {TAG_COLUMN} = '{country_cd.upper()}' 
                    and fuente_cd = '{source_cd}'"""))         # result
            for country_cd, source_cd 
            in sources_by_country.items()   
        ]
    )

    return df.drop(column_to_join)

def tag_by_vkbur(
    df: DataFrame,
    table_name: str,
    col: str = 'VKBUR',
) -> DataFrame:
    conf = get_current_conf()
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )
    VKBUR = {
        v:k 
        for k,v 
        in oc.to_container(
            conf.countries,
            resolve=True
        ).items()
    }

    df = reduce(
        DataFrame.unionByName,
        [
            (
                df
                .filter(F.expr(f"""
                    {col} like '{VKBUR[country_cd.upper()]}%' 
                    and fuente_cd = '{source_cd}'"""))
                .withColumn(TAG_COLUMN,F.lit(country_cd.upper()))
            )         # result
            for country_cd, source_cd
            in SOURCES_BY_COUNTRY.items()   
        ]
    )

    return df
    
def tag_by_land(
    df: DataFrame,
    table_name: str,
    col: str = 'LAND1',
) -> DataFrame:
    conf = get_current_conf()
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )

    df = reduce(
        DataFrame.unionByName,
        [
            df.filter(F.expr(f"""
                    {col} = '{country_cd.upper()}' 
                    and fuente_cd = '{source_cd}'"""))         # result
            for country_cd, source_cd
            in SOURCES_BY_COUNTRY.items()   
        ]
    )

    return df

def tag_by_vkorg(
    df: DataFrame,
    table_name: str,
    col: str = 'VKORG',
) -> DataFrame:
    conf = get_current_conf()
    spark = get_spark()
    BRONZE_CATALOG = conf.bronze_catalog
    INTEGRATION_SCHEMA = conf.bronze_integration_schema
    COLUMN_TO_JOIN = f"{JOIN_PREFIX}VKORG"
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )

    return add_country(
        df,
        col=col,
        column_to_join=COLUMN_TO_JOIN,
        query=f"""
        SELECT 
        t1.VKORG as {COLUMN_TO_JOIN}, t2.LAND1 as {TAG_COLUMN}
        FROM {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.tvko as t1
        inner join {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.t001 as t2 on t1.BUKRS = t2.bukrs
        """,
        sources_by_country=SOURCES_BY_COUNTRY,
    )

def tag_by_bukrs(
    df: DataFrame,
    table_name: str,
    col: str = 'BUKRS',
) -> DataFrame:
    
    # t001
    spark = get_spark()
    conf = get_current_conf()
    BRONZE_CATALOG = conf.bronze_catalog
    INTEGRATION_SCHEMA = conf.bronze_integration_schema
    COLUMN_TO_JOIN = f"{JOIN_PREFIX}BUKRS"
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )
    
    return add_country(
        df,
        col=col,
        column_to_join=COLUMN_TO_JOIN,
        query=f"""
        Select 
        BUKRS as {COLUMN_TO_JOIN},
        LAND1 as {TAG_COLUMN}
        from {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.t001
        """,
        sources_by_country=SOURCES_BY_COUNTRY,
    )


def tag_by_werks(
    df: DataFrame,
    table_name: str,
    col: str = 'WERKS',
) -> DataFrame:
    
    conf = get_current_conf()
    BRONZE_CATALOG = conf.bronze_catalog
    INTEGRATION_SCHEMA = conf.bronze_integration_schema
    COLUMN_TO_JOIN = f"{JOIN_PREFIX}WERKS"
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )

    return add_country(
        df,
        col=col,
        column_to_join=COLUMN_TO_JOIN,
        query=f"""
        Select 
        t1.WERKS as {COLUMN_TO_JOIN},
        t2.LAND1 as {TAG_COLUMN}
        from {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.marc as t1
        INNER JOIN {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.t001w as t2 
        on t1.WERKS = t2.WERKS
    """,
        sources_by_country=SOURCES_BY_COUNTRY,
    )

def tag_by_pernr(
    df: DataFrame,
    table_name: str,
    col: str = 'PERNR',
) -> DataFrame:
    
    conf = get_current_conf()
    BRONZE_CATALOG = conf.bronze_catalog
    INTEGRATION_SCHEMA = conf.bronze_integration_schema
    COLUMN_TO_JOIN = f"{JOIN_PREFIX}PERNR"
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )

    return add_country(
        df,
        col=col,
        column_to_join=COLUMN_TO_JOIN,
        query=f"""
        Select 
        t1.PERNR as {COLUMN_TO_JOIN},
        t3.LAND1 as {TAG_COLUMN}
        from {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.pa9009 as t1
        INNER JOIN {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.pa0001 as t2 on t1.PERNR = t2.PERNR
        INNER JOIN {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.t001 as t3 on t2.BUKRS = t3.BUKRS
        """,
        sources_by_country=SOURCES_BY_COUNTRY,
    )


def tag_by_addrnumber(
    df: DataFrame,
    table_name: str,
    col: str = 'ADDRNUMBER',
) -> DataFrame:

    conf = get_current_conf()
    BRONZE_CATALOG = conf.bronze_catalog
    INTEGRATION_SCHEMA = conf.bronze_integration_schema
    COLUMN_TO_JOIN = f"{JOIN_PREFIX}ADDRNUMBER"
    SOURCES_BY_COUNTRY = retrieve_sources_by_country(
        conf.sap_integration[table_name].countries
    )

    return add_country(
        df,
        col=col,
        column_to_join=COLUMN_TO_JOIN,
        query=f"""
        SELECT
            ADDRNUMBER as {COLUMN_TO_JOIN},
            COUNTRY as {TAG_COLUMN}
        FROM {BRONZE_CATALOG}.{INTEGRATION_SCHEMA}.adrc
        """,
        sources_by_country=SOURCES_BY_COUNTRY,
    )

# Databricks notebook source
# MAGIC %sh
# MAGIC # pip install git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1

# COMMAND ----------
"""Data promotion (Bronze layer -> Silver layer)."""

# COMMAND ----------
import pyspark.sql.functions as F
from omegaconf import OmegaConf as oc
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.utils.tz import get_current_date
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from src.project import task_init

spark, dbutils, conf, docs = task_init()

# COMMAND ----------
# Tabla origen (Bronze)
BRONZE_CATALOG = conf.bronze_catalog
# Tabla destino (Silver normalizada)
SILVER_CATALOG = conf.silver_catalog

# lo uso para re-ejecutar una o mas tablas sin que se ejecute todo
# si viene vacio ejecuta todo de lo contrario solo lo que se envia.
# para que funcione se tiene que enviar el parametro ejemplo: --execute_silver '["znmvar_resventa", "pa9007"]'
SILVER_TO_PROCESS = conf.execute_silver

# COMMAND ----------
# voy y leo mis tablas de configuracion en la carpeta sap_silver_normalizer
# no me funen es mi primera vez usando omegaconf :D
NORMALIZER_CONFIG = oc.select(
    conf.params,
    "sap_silver_normalizer",
    default=None,
)

# Leo mis esquemas y particiones (si en dado caso aplica)
SCHEMA_CONFIGS = NORMALIZER_CONFIG.get("schema", {})
current_date = get_current_date()
filtered_schema_configs = SCHEMA_CONFIGS

# aqui realizo la validacion, para filtrar solo el que necesito.
if SILVER_TO_PROCESS:
    filtered_schema_configs = {
        k: v for k, v in SCHEMA_CONFIGS.items() if k in SILVER_TO_PROCESS
    }

print(f"Tablas para normalizar: {list(filtered_schema_configs.keys())}")

# COMMAND ----------
# Procesar cada tabla leida, siempre tomar en cuenta si le mandan el parametro de solo ejecutar algunas tablas
for table_name, table_conf in filtered_schema_configs.items():
    print(f"\n Procesando tabla: {table_name}")

    # Busco columnas y configuración (como particiones)
    column_defs = table_conf.get("cols", [])
    config = table_conf.get("config", {})
    partition_cols = config.get("partition_cols", [])
    print(partition_cols)

    # Tabla base
    bronze_table = f"{BRONZE_CATALOG}.sap_integration.{table_name}"

    try:
        df = spark.read.table(bronze_table)
    except Exception as e:
        print(f"No puede leer Bronze por alguna razon: {bronze_table}\n{e}")
        continue

    # Aplicar casteo y renombramientos
    for col_def in column_defs:
        name_col = col_def["name"]
        dtype = col_def.get("type")
        rename = col_def.get("rename", name_col)

        # Verificar que exista en el DataFrame
        if name_col not in df.columns:
            print(f"Columna '{name_col}' no encontrada en la tabla: {table_name}")
            continue

        # Se tiene el nombre de la columna si no esta mapeada
        # en el esquema se usa el nombre original del esquema.
        col_expr = F.col(name_col)
        if dtype:
            col_expr = col_expr.cast(dtype)

        df = df.withColumn(rename, col_expr)

    # Seleccionar solo las columnas finales (renombradas)
    final_cols = [col_def.get("rename", col_def["name"]) for col_def in column_defs]
    df = df.select(*final_cols)

    # configuracion de tablas para el esquema silver catalog
    # esta es la tabla destino.

    db_name = SILVER_CATALOG
    schema_name = "sap_integration"
    full_table_name = f"{db_name}.{schema_name}.{table_name}"
    full_table_path = resolve_full_table_path(full_table_name)

    df_to_persist = docs.apply_databricks_table_metadata(
        df,
        full_table_name,
        must_exist=False,
    )

    # Configurar escritura
    df_writer = (
        DataFrameWriterPlaceholder()
        .mode("overwrite")
    )

    if partition_cols:
        df_writer = (
            df_writer
            .option("mergeSchema", "true")
            .partitionBy(*partition_cols)
            .option("partitionOverwriteMode", "dynamic")
        )
        print(f"Particionando por columnas: {partition_cols}")
    else:
        df_writer = (
            df_writer
            .option("overwriteSchema", "true")
        )
        print("No tiene particion")

    # Escritura aqui va lo que necesito guardar
    try:
        write_to_datalake(
            df_to_persist,
            df_writer,
            full_table_name=full_table_name,
            full_table_path=full_table_path,
            retention_days=7,
        )
        print(f"Tabla Silver creada: {full_table_path}")
    except Exception as e:
        print(f"Error escribiendo tabla Silver: {full_table_path}\n{e}")

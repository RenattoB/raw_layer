from __future__ import annotations
import json, os
from datetime import timedelta
from typing import Any, Dict, Optional

from omegaconf import DictConfig, OmegaConf
from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from src.utils.logging_config import get_logger
from src.utils.mongo_adapter import load_mongo_schema_from_yaml, get_index_from_conf
from pycoritas.connectors.mongo_db import read_df_from_mongo
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycoritas.utils.tz import get_current_date
from pycolines.core.databricks.utils import get_spark


logger = get_logger(__name__)

def ensure_dict_config(cfg: Any) -> DictConfig:
    """Garantiza que la configuración es un DictConfig."""
    if isinstance(cfg, DictConfig):
        return cfg
    if hasattr(cfg, "to_dict"):
        return OmegaConf.create(cfg.to_dict())
    if isinstance(cfg, dict):
        return OmegaConf.create(cfg)
    return OmegaConf.create({"value": cfg})

def build_mongo_aggregation_pipeline(cfg: Dict[str, Any]) -> Optional[str]:
    """
    Construye una aggregation pipeline con reemplazo de tokens de fecha.
    """
    raw = cfg.get("pipeline")
    if not raw:
        logger.info("🔸  build_mongo_aggregation_pipeline → sin pipeline → lectura FULL")
        return None

    base_py = OmegaConf.to_container(raw, resolve=True)
    today = get_current_date().strftime("%Y-%m-%d")
    days_back = int(cfg.get("days_back", 15))
    min_date = (get_current_date() - timedelta(days=days_back)).strftime("%Y-%m-%d")

    pipeline_json = (
        json.dumps(base_py)
        .replace("$$MAX_DATE", today)
        .replace("$$MIN_DATE", min_date)
    )
    logger.info("🔸  build_mongo_aggregation_pipeline → pipeline aplicado: %s", pipeline_json)
    return pipeline_json

def resolve_mongo_db_and_collection_names(conf, alias: str, coll_key: str) -> tuple[str, str]:
    """
    Resuelve los nombres reales de MongoDB para un alias dado.
    """

    root = ensure_dict_config(getattr(conf, "params", conf))
    db_node = OmegaConf.select(root, f"{alias}.db")

    coll_node = OmegaConf.select(root, f"{alias}.{coll_key}")

    db_name = db_node if isinstance(db_node, str) else OmegaConf.to_container(db_node, resolve=True)
    coll_name = coll_node if isinstance(coll_node, str) else OmegaConf.to_container(coll_node, resolve=True)

    if not db_name or not coll_name:
        raise KeyError(f"{alias}.{coll_key} no definido en conf.yaml")

    logger.info("🔸 resolve_mongo_db_and_collection_names('%s') → %s.%s", alias, db_name, coll_name)
    return db_name, coll_name

def build_delta_writer(cfg: Dict[str, Any]) -> DataFrameWriterPlaceholder:
    """
    Prepara el writer - EXTENDIDO para manejar MongoDB
    """
    opts = cfg.get("write_options", {})
    part_cols = cfg.get("partition_cols", [])
    merge_keys = cfg.get("merge_keys", [])  # 🆕 Para MongoDB
    mode = opts.get("mode", "overwrite")
    
    logger.info("🔸 build_delta_writer() → opciones: %s", {
        "opts": opts, 
        "partition_cols": part_cols,
        "merge_keys": merge_keys
    })

    # 🆕 LÓGICA ESPECIAL para datos MongoDB
    if merge_keys and mode == "append":
        return build_smart_append_writer(cfg)
    
    # ✅ LÓGICA ORIGINAL (sin cambios)
    writer = DataFrameWriterPlaceholder().mode(mode)
    if part_cols:
        writer = (
            writer.partitionBy(*part_cols)
            .option("mergeSchema", opts.get("mergeSchema", True))
            .option("partitionOverwriteMode", opts.get("partitionOverwriteMode", "dynamic"))
        )
    else:
        writer = writer.option("overwriteSchema", opts.get("overwriteSchema", True))

    return writer

def build_smart_append_writer(cfg: Dict[str, Any]):
    """Append inteligente que evita duplicados"""
    
    spark = get_spark()

    def smart_append(df):
        table_path = cfg.get("table_path")
        merge_keys = cfg.get("merge_keys", [])
        part_cols = cfg.get("partition_cols", [])
        
        if table_path and DeltaTable.isDeltaTable(spark, table_path):
            # Tabla existe - hacer append sin duplicados
            existing = spark.read.format("delta").load(table_path)
            new_only = df.join(existing.select(*merge_keys), merge_keys, "left_anti")
            
            logger.info(f"🔍 Filtrando duplicados...")
            
            if not new_only.isEmpty():
                writer = new_only.write.format("delta").mode("append")
                if part_cols:
                    writer = writer.partitionBy(*part_cols)
                return writer
            else:
                return df.limit(0).write
        else:
            # Primera vez
            writer = df.write.format("delta").mode("overwrite")
            if part_cols:
                writer = writer.partitionBy(*part_cols)
            return writer
    
    return smart_append

def sync_mongo_collection_to_datalake(spark, conf, cfg_yaml: Dict[str, Any], env: str) -> None:
    """
    Realiza la sincronización de una colección Mongo → Delta.
    """
    logger.info("=" * 60)
    logger.info("🔷 Inicio sync_mongo_collection_to_datalake() YAML: %s", cfg_yaml.get("datalake_table"))
    logger.debug("Config:\n%s", OmegaConf.to_yaml(cfg_yaml))

    try:
        db_name, coll_name = resolve_mongo_db_and_collection_names(conf, cfg_yaml["db"], cfg_yaml["collection"])
    except KeyError as e:
        logger.error("❌ Error al resolver nombres de Mongo: %s", e)
        return

    try:
        schema = (
            load_mongo_schema_from_yaml(cfg_yaml["schema_group"], cfg_yaml["schema_name"])
            if cfg_yaml.get("schema_group")
            else None
        )
        if schema and not isinstance(schema, StructType):
            raise ValueError("El esquema cargado no es un StructType válido")

        pipeline = build_mongo_aggregation_pipeline(cfg_yaml)
        logger.debug("[DEBUG] pipeline=%r, schema=%r", pipeline, schema)

        df: DataFrame = read_df_from_mongo(
            db_name,
            coll_name,
            os.environ.get("MONGO_AD_URI"),
            schema=schema,
            pipeline=pipeline,
        )

        if not df.head(1):
            logger.warning("⚠️  DataFrame vacío – se omite escritura")
            return

        target = cfg_yaml["datalake_table"].replace("${env}", env)
        write_to_datalake(
            df,
            build_delta_writer(cfg_yaml),
            full_table_name=target,
            full_table_path=resolve_full_table_path(target),
            retention_days=int(cfg_yaml.get("retention_days", 7)),
        )
        logger.info("✓ Finalizado → %s", target)

    except Exception as e:
        logger.exception("❌ Error durante sync de %s.%s: %s", db_name, coll_name, e)
from __future__ import annotations
import json, os
from datetime import timedelta
from typing import Any, Dict, Optional

from omegaconf import DictConfig, OmegaConf, ListConfig
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from src.utils.logging_config import get_logger
from src.utils.mongo_config import ensure_dict_config, validate_schema
from pycoritas.connectors.couchbase import read_from_couchbase
from pycoritas.connectors.datalake import write_to_datalake
from pycoritas.orchestration.databricks import resolve_full_table_path
from pycolines.core.utils.pyspark import DataFrameWriterPlaceholder
from pycolines.core.utils.catalogs import get_current_conf
from pycoritas.utils.tz import get_current_date

logger = get_logger(__name__)

def load_couchbase_schema_from_yaml(schema_group: str, schema_name: str) -> Union[StructType, None]:
    """
    El esquema se carga desde conf.yaml según el grupo y nombre para Couchbase.
    Busca en: couchbase.schema.{schema_group}.{schema_name}
    """
    try:
        cfg = get_current_conf()
        root = ensure_dict_config(getattr(cfg, "params", cfg))

        # Buscar en couchbase.schema.{schema_group}.{schema_name}
        node = OmegaConf.select(
            root, f"couchbase.schema.{schema_group}.{schema_name}".replace("-", "_"), default=None
        )

        if node is None:
            # Fallback con mappings si existen
            mapped = OmegaConf.select(root, f"mappings.couchbase.{schema_group}", default=schema_group)
            node = OmegaConf.select(
                root, f"couchbase.schema.{mapped}.{schema_name}".replace("-", "_"), default=None
            )

        if node is None:
            logger.warning("⚠️  No se encontró esquema Couchbase para %s.%s", schema_group, schema_name)
            return None

        if not isinstance(node, (DictConfig, ListConfig)):
            node = OmegaConf.create(node)

        fields = OmegaConf.to_container(node, resolve=True)
        validate_schema(fields)

        return StructType.fromJson({"type": "struct", "fields": fields})
        
    except Exception as e:
        logger.warning("⚠️  Error cargando esquema Couchbase %s.%s: %s", schema_group, schema_name, e)
        return None

def load_schema_for_couchbase(schema_group: str, schema_name: str) -> Optional[StructType]:
    """
    Carga schema específico desde configuración.
    Nota: read_from_couchbase ya maneja schema automático internamente.
    """
    try:
        schema = load_couchbase_schema_from_yaml(schema_group, schema_name)
        logger.info("🔸  Schema específico Couchbase cargado: %s.%s", schema_group, schema_name)
        return schema
    except Exception as e:
        logger.warning("⚠️  Error cargando schema específico %s.%s: %s", schema_group, schema_name, e)
        return None

def extract_bucket_scope_from_path(yml_file_path: Path) -> tuple[str, str]:
    """
    Extrae bucket y scope desde la ruta del archivo YAML.
    Ejemplo: conf/base/parameters/couchbase_sync/daily/XLead/gt/route-clients.yml
    → bucket: XLead, scope: gt
    """
    try:
        parts = yml_file_path.parts
        # Buscar el índice de 'couchbase_sync'
        sync_index = None
        for i, part in enumerate(parts):
            if 'couchbase_sync' in part:
                sync_index = i
                break
        
        if sync_index is not None and len(parts) >= sync_index + 4:
            # parts[sync_index + 1] = frequency (daily/hourly)
            # parts[sync_index + 2] = bucket
            # parts[sync_index + 3] = scope
            bucket = parts[sync_index + 2]
            scope = parts[sync_index + 3]
            logger.info("🔸 extract_bucket_scope_from_path: %s → bucket=%s, scope=%s", 
                       yml_file_path.name, bucket, scope)
            return bucket, scope
        else:
            logger.warning("⚠️  No se pudo extraer bucket/scope de la ruta: %s", yml_file_path)
            return None, None
    except Exception as e:
        logger.warning("⚠️  Error extrayendo bucket/scope de ruta %s: %s", yml_file_path, e)
        return None, None

def build_couchbase_filter(cfg: Dict[str, Any]) -> Optional[str]:
    """
    Construye filtro Couchbase desde filter_expr con soporte extendido de tokens de fecha.
    Tokens soportados: $$TODAY, $$YESTERDAY, $$MIN_DATE, $$MAX_DATE (y versiones $)
    """
    filter_expr = cfg.get("filter_expr") or cfg.get("filter")
    
    if not filter_expr:
        logger.info("🔸  Sin filter_expr → lectura FULL")
        return None

    # 🆕 CALCULAR TODAS LAS FECHAS DE UNA VEZ
    current_date = get_current_date()
    today = current_date.strftime("%Y-%m-%d")
    yesterday = (current_date - timedelta(days=1)).strftime("%Y-%m-%d")
    
    # Para MIN_DATE, usar days_back si está definido
    days_back = int(cfg.get("days_back", 15))
    min_date = (current_date - timedelta(days=days_back)).strftime("%Y-%m-%d")

    # 🆕 DETECTAR SI HAY ALGÚN TOKEN DE FECHA
    date_tokens = ["$$TODAY", "$$YESTERDAY", "$$MIN_DATE", "$$MAX_DATE", 
                   "$TODAY", "$YESTERDAY", "$MIN_DATE", "$MAX_DATE"]
    
    has_date_tokens = any(token in filter_expr for token in date_tokens)
    
    if has_date_tokens:
        # 🆕 REEMPLAZAR TODOS LOS TOKENS
        filter_expr = (
            filter_expr.replace("$$TODAY", f"'{today}'")
                      .replace("$$YESTERDAY", f"'{yesterday}'")
                      .replace("$$MAX_DATE", f"'{today}'")
                      .replace("$$MIN_DATE", f"'{min_date}'")
                      .replace("$TODAY", f"'{today}'")
                      .replace("$YESTERDAY", f"'{yesterday}'")
                      .replace("$MAX_DATE", f"'{today}'")
                      .replace("$MIN_DATE", f"'{min_date}'")
        )
        
        logger.info("🔸  Tokens reemplazados: TODAY=%s, YESTERDAY=%s, MIN_DATE=%s (days_back=%d)", 
                   today, yesterday, min_date, days_back)
    
    logger.info("🔸  Filter aplicado: %s", filter_expr)
    return filter_expr

def get_couchbase_read_options(cfg_yaml: Dict[str, Any]) -> Dict[str, str]:
    """
    Obtiene las opciones de lectura específicas de Couchbase desde la configuración YAML.
    """
    couchbase_options = cfg_yaml.get("couchbase_options", {})
    
    # Opciones por defecto
    default_options = {
        "idFieldName": "__META_ID",
        "timeout": "40s"
    }
    
    # Combinar opciones por defecto con las específicas del YAML
    read_options = {**default_options, **couchbase_options}
    
    logger.info("🔸  get_couchbase_read_options → opciones: %s", read_options)
    return read_options

def build_delta_writer(cfg: Dict[str, Any]) -> DataFrameWriterPlaceholder:
    """
    Prepara el writer para escritura a Delta Lake.
    Reutiliza la misma lógica que MongoDB sync.
    """
    opts = cfg.get("write_options", {})
    part_cols = cfg.get("partition_cols", [])
    logger.info("🔸  build_delta_writer() → opciones: %s", {"opts": opts, "partition_cols": part_cols})

    writer = DataFrameWriterPlaceholder().mode(opts.get("mode", "overwrite"))
    if part_cols:
        writer = (
            writer.partitionBy(*part_cols)
            .option("mergeSchema", opts.get("mergeSchema", True))
            .option("partitionOverwriteMode", opts.get("partitionOverwriteMode", "dynamic"))
        )
    else:
        writer = writer.option("overwriteSchema", opts.get("overwriteSchema", True))

    return writer

def create_schema_if_not_exists(spark, full_table_name: str):
    """
    Crea el schema automáticamente si no existe.
    Ejemplo: couchbase_sync_dev.xlead_gt.route_clients → crea schema xlead_gt
    """
    try:
        # Extraer catalog y schema del nombre completo
        parts = full_table_name.split(".")
        if len(parts) >= 3:
            catalog = parts[0]
            schema = parts[1]
            schema_full_name = f"{catalog}.{schema}"
            
            logger.info("🔧 Verificando schema: %s", schema_full_name)
            
            # Crear schema si no existe
            create_schema_sql = f"CREATE SCHEMA IF NOT EXISTS {schema_full_name}"
            spark.sql(create_schema_sql)
            logger.info("✅ Schema asegurado: %s", schema_full_name)
        else:
            logger.warning("⚠️  Nombre de tabla no tiene formato catalog.schema.table: %s", full_table_name)
    except Exception as e:
        logger.warning("⚠️  Error creando schema para %s: %s", full_table_name, e)

def sync_couchbase_collection_to_datalake(spark, conf, cfg_yaml: Dict[str, Any], env: str, yml_file_path: Path = None) -> Optional[int]:
    """
    Sincronización Couchbase → Delta con soporte multi-país.
    """
    import threading
    thread_id = threading.current_thread().name.replace("ThreadPoolExecutor-", "T")
    
    # Obtener country_cd si existe (para multi-país)
    country_cd = cfg_yaml.get("country_cd")
    
    if country_cd:
        collection_id = f"{cfg_yaml.get('bucket')}.{cfg_yaml.get('scope')}.{cfg_yaml.get('collection')}.{country_cd.upper()}"
    else:
        collection_id = f"{cfg_yaml.get('bucket')}.{cfg_yaml.get('scope')}.{cfg_yaml.get('collection')}"
    
    process_id = f"[{thread_id}][{collection_id}]"
    
    logger.info("=" * 80)
    logger.info("🔷 %s INICIO SYNC", process_id)
    
    try:
        bucket_name = cfg_yaml.get("bucket")
        scope_name = cfg_yaml.get("scope", "_default")
        collection_name = cfg_yaml.get("collection")
        
        # ┌─────────────────────────────────────────────────────────┐
        # │ Configuración Multi-País                                │
        # └─────────────────────────────────────────────────────────┘
        
        connection_identifier = None
        filter_expr = None
        
        if country_cd:
            # Resolver connection_identifier basado en el país
            temp_conf = OmegaConf.merge(cfg_yaml, {"country_cd": country_cd})

            key = country_cd.lower()
            connection_identifier = conf["country_uri_region_map"].get(key)
            logger.info("🌍 %s País: %s → Región/Cluster: %s", 
                       process_id, country_cd.upper(), connection_identifier)
            
            # Obtener el campo de país desde la configuración
            country_field = temp_conf.get("country_field", "country")
            
            # Construir filtro de país
            country_filter = f"{country_field} = '{country_cd.upper()}'"
            
            # Combinar con filter_expr adicional si existe
            additional_filter = build_couchbase_filter(temp_conf)
            
            if additional_filter:
                filter_expr = f"({country_filter}) AND ({additional_filter})"
                logger.info("🔍 %s Filtro combinado: país + adicional", process_id)
            else:
                filter_expr = country_filter
                logger.info("🔍 %s Filtro: solo país", process_id)
                
            logger.info("📝 %s Filtro final: %s", process_id, filter_expr)
            
        else:
            # Proceso normal sin multi-país
            connection_identifier = conf.couchbase_settings.connection_identifier
            filter_expr = build_couchbase_filter(cfg_yaml)
            
            if filter_expr:
                logger.info("🔍 %s Filtro: %s", process_id, filter_expr)
            else:
                logger.info("🔍 %s Sin filtro - lectura completa", process_id)
        
        # ┌─────────────────────────────────────────────────────────┐
        # │ Lectura desde Couchbase                                 │
        # └─────────────────────────────────────────────────────────┘
        
        # Obtener opciones de lectura
        read_options = get_couchbase_read_options(cfg_yaml)
        
        # Cargar schema si está definido
        schema = None
        if cfg_yaml.get("schema_group") and cfg_yaml.get("schema_name"):
            schema = load_schema_for_couchbase(cfg_yaml["schema_group"], cfg_yaml["schema_name"])
        
        logger.info("📖 %s Iniciando lectura desde Couchbase...", process_id)
        
        # IMPORTANTE: Agregar connection_identifier al read
        df: DataFrame = read_from_couchbase(
            bucket=bucket_name,
            scope=scope_name,
            collection=collection_name,
            schema=schema,
            filterExpr=filter_expr,
            couchbase_connection_identifier=connection_identifier,  # ← CRÍTICO
            **read_options
        )
        
        # Verificar si hay datos
        sample_row = df.head(1)
        if not sample_row:
            logger.warning("⚠️ %s DataFrame vacío – se omite escritura", process_id)
            return 0
        
        # Contar registros
        logger.info("📊 %s Contando registros...", process_id)
        record_count = df.count()
        logger.info("📊 %s Total registros: %s", process_id, f"{record_count:,}")
        
        if record_count == 0:
            logger.warning("⚠️ %s 0 registros encontrados – se omite escritura", process_id)
            return 0
        
        # ┌─────────────────────────────────────────────────────────┐
        # │ Preparación para escritura                              │
        # └─────────────────────────────────────────────────────────┘
        
        # Agregar columna de país si es necesario (para particionamiento)
        if country_cd:
            country_field = cfg_yaml.get("country_field", "country")
            
            # Solo agregar si no existe
            if country_field not in df.columns:
                from pyspark.sql.functions import lit
                df = df.withColumn(country_field, lit(country_cd.lower()))
                logger.info("➕ %s Agregada columna '%s' con valor '%s'", 
                          process_id, country_field, country_cd.lower())
            else:
                # Asegurar que esté en lowercase para consistencia
                from pyspark.sql.functions import lower
                df = df.withColumn(country_field, lower(df[country_field]))
        
        # Preparar tabla destino
        if cfg_yaml.get("datalake_table"):
            target = cfg_yaml["datalake_table"].replace("${env}", env).lower()
        else:
            # Generar automáticamente
            clean_collection = collection_name.replace("-", "_")
            target = f"couchbase_sync_{env}.{bucket_name}_{scope_name}.{clean_collection}".lower()
        
        logger.info("🎯 %s Tabla destino: %s", process_id, target)
        
        # Crear schema si no existe
        create_schema_if_not_exists(spark, target)
        
        # ┌─────────────────────────────────────────────────────────┐
        # │ Escritura a Delta Lake                                  │
        # └─────────────────────────────────────────────────────────┘
        
        logger.info("💾 %s Escribiendo %s registros a Delta Lake...", 
                   process_id, f"{record_count:,}")
        
        write_to_datalake(
            df,
            build_delta_writer(cfg_yaml),
            full_table_name=target,
            full_table_path=resolve_full_table_path(target),
            retention_days=int(cfg_yaml.get("retention_days", 7)),
        )
        
        logger.info("✅ %s COMPLETADO → %s (%s registros)", 
                   process_id, target, f"{record_count:,}")
        return record_count
        
    except Exception as e:
        logger.exception("❌ %s ERROR durante sync: %s", process_id, e)
        return None
    finally:
        logger.info("🔶 %s FIN SYNC", process_id)
        logger.info("=" * 80)
        
def bulk_validate_yamls(yaml_configs: list) -> Dict[str, Any]:
    """
    Valida múltiples configuraciones YAML antes de la ejecución.
    Retorna resumen de validación.
    """
    logger.info("🔍 Validando %d configuraciones YAML...", len(yaml_configs))
    
    validation_summary = {
        "total": len(yaml_configs),
        "valid": 0,
        "invalid": 0,
        "warnings": 0,
        "details": []
    }
    
    for yml_file, cfg_yaml in yaml_configs:
        result = {
            "file": yml_file.name,
            "status": "valid",
            "issues": []
        }
        
        # Validaciones básicas (campos requeridos)
        required_fields = ["bucket", "collection"]
        for field in required_fields:
            if not cfg_yaml.get(field):
                result["issues"].append(f"Campo requerido faltante: {field}")
                result["status"] = "invalid"
        
        # Validar que scope existe o se puede inferir
        if not cfg_yaml.get("scope"):
            result["issues"].append("scope no definido, se usará '_default'")
            result["status"] = "warning" if result["status"] == "valid" else result["status"]
        
        # Validaciones de advertencia
        if cfg_yaml.get("filter") and not cfg_yaml.get("days_back"):
            result["issues"].append("filter definido pero sin days_back - puede que el filtro no funcione correctamente")
            result["status"] = "warning" if result["status"] == "valid" else result["status"]
        
        if cfg_yaml.get("partition_cols") and not isinstance(cfg_yaml["partition_cols"], list):
            result["issues"].append("partition_cols debe ser una lista")
            result["status"] = "invalid"
        
        # Validar opciones de Couchbase
        couchbase_options = cfg_yaml.get("couchbase_options", {})
        if couchbase_options.get("timeout") and not isinstance(couchbase_options["timeout"], str):
            result["issues"].append("couchbase_options.timeout debe ser string (ej: '40s')")
            result["status"] = "warning" if result["status"] == "valid" else result["status"]
        
        # Actualizar contadores
        if result["status"] == "valid":
            validation_summary["valid"] += 1
        elif result["status"] == "warning":
            validation_summary["warnings"] += 1
            validation_summary["valid"] += 1  # warnings se consideran válidos para procesamiento
        else:
            validation_summary["invalid"] += 1
        
        validation_summary["details"].append(result)
    
    # Log del resumen
    logger.info("📋 Validación completada:")
    logger.info("  ✅ Válidos: %d", validation_summary["valid"])
    logger.info("  ⚠️  Con advertencias: %d", validation_summary["warnings"])
    logger.info("  ❌ Inválidos: %d", validation_summary["invalid"])
    
    # Log de problemas específicos
    for detail in validation_summary["details"]:
        if detail["issues"]:
            status_icon = "⚠️" if detail["status"] == "warning" else "❌"
            logger.info("  %s %s: %s", status_icon, detail["file"], "; ".join(detail["issues"]))
    
    return validation_summary

def get_collection_info(bucket_name: str, scope_name: str, collection_name: str) -> Dict[str, Any]:
    """
    Obtiene información básica de la colección usando la función de pycoritas.
    """
    try:
        logger.info("🔍 Obteniendo información de %s.%s.%s", bucket_name, scope_name, collection_name)
        
        # Usar la función real para obtener una muestra
        sample_df = read_from_couchbase(
            bucket=bucket_name,
            scope=scope_name,
            collection=collection_name,
            timeout="10s"  # Timeout corto para testing
        ).limit(1)
        
        # Obtener información básica
        columns = sample_df.columns
        sample_row = sample_df.head(1)
        
        return {
            "accessible": True,
            "column_count": len(columns),
            "columns": columns,
            "has_data": len(sample_row) > 0,
            "sample_id": sample_row[0]["__META_ID"] if sample_row and "__META_ID" in sample_row[0] else None
        }
        
    except Exception as e:
        logger.warning("⚠️  Error obteniendo información de %s.%s.%s: %s", 
                      bucket_name, scope_name, collection_name, e)
        return {
            "accessible": False,
            "error": str(e),
            "column_count": -1,
            "columns": [],
            "has_data": False
        }

def bulk_sync_collections(spark, conf, yaml_configs: list, env: str, max_concurrent: int = 3) -> Dict[str, Any]:
    """
    Función de conveniencia para sincronizar múltiples colecciones con control de concurrencia.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    import time
    
    logger.info("🚀 Iniciando sincronización en lote de %d colecciones", len(yaml_configs))
    start_time = time.time()
    
    results = {
        "successful": 0,
        "failed": 0,
        "total_records": 0,
        "details": []
    }
    
    def sync_single(cfg_yaml):
        collection_id = f"{cfg_yaml.get('bucket', 'unknown')}.{cfg_yaml.get('collection', 'unknown')}"
        try:
            records = sync_couchbase_collection_to_datalake(spark, conf, cfg_yaml, env, None)
            return {"collection": collection_id, "status": "success", "records": records or 0}
        except Exception as e:
            logger.exception("Error en %s: %s", collection_id, e)
            return {"collection": collection_id, "status": "error", "records": 0, "error": str(e)}
    
    with ThreadPoolExecutor(max_workers=max_concurrent) as executor:
        future_to_config = {executor.submit(sync_single, cfg): cfg for cfg in yaml_configs}
        
        for future in as_completed(future_to_config):
            result = future.result()
            results["details"].append(result)
            
            if result["status"] == "success":
                results["successful"] += 1
                results["total_records"] += result["records"]
            else:
                results["failed"] += 1
    
    results["duration_seconds"] = time.time() - start_time
    logger.info("🏁 Sincronización en lote completada: %d exitosos, %d fallidos, %d registros totales", 
               results["successful"], results["failed"], results["total_records"])
    
    return results
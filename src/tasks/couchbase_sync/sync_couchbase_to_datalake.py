# Databricks notebook source
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  Couchbase → Delta Sync Launcher (Multi-Country Support)
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

# COMMAND ----------
import glob
from pathlib import Path
from pprint import pprint
from concurrent.futures import ThreadPoolExecutor, as_completed

from omegaconf import OmegaConf as oc

from src.project import task_init
from src.utils.couchbase_sync_engine import sync_couchbase_collection_to_datalake
from src.utils.logging_config import get_logger

# ┌─────────────────────────────────────────────────────────────┐
# │ 1. Setup inicial                                            │
# └─────────────────────────────────────────────────────────────┘

logger = get_logger("couchbase_sync_driver")
spark, dbutils, conf, _ = task_init()

WIDGET_KEYS = ("env", "frequency", "yml_glob", "bucket_name", "collection_name", "max_workers", "countries")
for key in WIDGET_KEYS:
    dbutils.widgets.text(key, "")

ENV = dbutils.widgets.get("env") or conf.env
FREQUENCY = dbutils.widgets.get("frequency") or "daily"
YML_GLOB = dbutils.widgets.get("yml_glob") or "**/*.yml"
SINGLE_BUCKET = dbutils.widgets.get("bucket_name") or ""
SINGLE_COLL = dbutils.widgets.get("collection_name") or ""
MAX_WORKERS = int(dbutils.widgets.get("max_workers") or "4")
COUNTRIES_OVERRIDE = dbutils.widgets.get("countries") or ""  # Lista de países opcional

# COMMAND ----------
# ┌─────────────────────────────────────────────────────────────┐
# │ 2. Localizar archivos YAML                                  │
# └─────────────────────────────────────────────────────────────┘

repo_root = Path.cwd()
while repo_root != repo_root.parent and not (repo_root / "conf").exists():
    repo_root = repo_root.parent

root_yaml_path = repo_root / "conf" / "base" / "parameters" / "couchbase_sync" / FREQUENCY

logger.info("🔎 Resolviendo YAMLs")
logger.info("┌─────────────────────────────────────────────")
logger.info("│ Configuración:")
logger.info("│   • Ambiente: %s", ENV)
logger.info("│   • Frecuencia: %s", FREQUENCY)
logger.info("│   • Países override: %s", COUNTRIES_OVERRIDE if COUNTRIES_OVERRIDE else "Usar config YAML")
logger.info("│   • Max workers: %d", MAX_WORKERS)
logger.info("└─────────────────────────────────────────────")

# Resolver archivos YAML
if SINGLE_BUCKET and SINGLE_COLL:
    yml_paths = [root_yaml_path / SINGLE_BUCKET / f"{SINGLE_COLL}.yml"]
    logger.info("→ Modo puntual: %s / %s", SINGLE_BUCKET, SINGLE_COLL)
else:
    pattern = str(root_yaml_path / YML_GLOB)
    yml_paths = [Path(p) for p in glob.glob(pattern, recursive=True)]
    logger.info("→ Modo batch, patrón: %s", pattern)

if not yml_paths:
    logger.warning("⚠️ No se encontraron archivos YAML para procesar. Abortando ejecución.")
    dbutils.notebook.exit("No YAML files found – aborting run.")

logger.info("📁 Se procesarán %d archivos YAML", len(yml_paths))

# COMMAND ----------
# ┌─────────────────────────────────────────────────────────────┐
# │ 3. Funciones de procesamiento                               │
# └─────────────────────────────────────────────────────────────┘

def process_multi_country_yaml(yml_file, cfg_yaml):
    """Procesa un YAML con soporte multi-país."""
    
    # Determinar lista de países
    if COUNTRIES_OVERRIDE:
        countries = [c.strip().lower() for c in COUNTRIES_OVERRIDE.split(",")]
        logger.info("📍 Usando países del widget: %s", countries)
    else:
        countries = cfg_yaml.get("countries_to_process", [])
        logger.info("📍 Usando países del YAML: %s", countries)
    
    if not countries:
        logger.error("❌ No se especificaron países para procesar")
        return None
    
    # Sincronizar cada país
    results = []
    total_records = 0
    
    logger.info("┌─────────────────────────────────────────────")
    logger.info("│ Iniciando sincronización multi-país")
    logger.info("│ Colección: %s", cfg_yaml.get("collection"))
    logger.info("│ Países: %s", ", ".join([c.upper() for c in countries]))
    logger.info("└─────────────────────────────────────────────")
    
    for country_cd in countries:
        try:
            logger.info("")
            logger.info("🌍 Procesando país: %s", country_cd.upper())
            logger.info("─" * 45)
            
            # Crear configuración específica del país
            country_cfg = oc.merge(cfg_yaml, {"country_cd": country_cd})
            
            # Sincronizar
            records = sync_couchbase_collection_to_datalake(
                spark, conf, country_cfg, ENV, yml_file
            )
            
            if records is not None:
                total_records += records
                results.append({
                    "country": country_cd.upper(),
                    "records": records,
                    "status": "✅"
                })
                logger.info("✅ País %s completado: %s registros", 
                          country_cd.upper(), f"{records:,}")
            else:
                results.append({
                    "country": country_cd.upper(),
                    "records": 0,
                    "status": "⚠️"
                })
                logger.warning("⚠️ País %s sin datos o con error", country_cd.upper())
                
        except Exception as e:
            logger.error("❌ Error en país %s: %s", country_cd.upper(), str(e))
            results.append({
                "country": country_cd.upper(),
                "records": 0,
                "status": "❌"
            })
            # Continuar con el siguiente país
    
    # Resumen
    logger.info("")
    logger.info("╔═════════════════════════════════════════════╗")
    logger.info("║ RESUMEN MULTI-PAÍS                         ║")
    logger.info("╠═════════════════════════════════════════════╣")
    for result in results:
        logger.info("║ %s %s: %8s registros         ║", 
                   result["status"], result["country"], f"{result['records']:,}")
    logger.info("╠═════════════════════════════════════════════╣")
    logger.info("║ TOTAL: %15s registros         ║", f"{total_records:,}")
    logger.info("╚═════════════════════════════════════════════╝")
    
    return total_records

# En el driver, forzar multi_country_sync para todos
def process_single_yaml(yml_file):
    try:
        raw_cfg = oc.load(str(yml_file))
        cfg_yaml = oc.merge(oc.create({"env": ENV}), raw_cfg)

        if not (cfg_yaml.get("enabled", True) and cfg_yaml.get("frequency") == FREQUENCY):
            logger.info("⏭️ Saltando %s: no está habilitado", yml_file.name)
            return None

        # ┌─────────────────────────────────────────────────────────┐
        # │ FORZAR multi-país para TODA configuración              │
        # └─────────────────────────────────────────────────────────┘
        
        # Si no tiene multi_country_sync, lo agregamos automáticamente
        if not cfg_yaml.get("multi_country_sync"):
            logger.warning("⚠️  %s no tiene multi_country_sync. Activando automáticamente.", yml_file.name)
            cfg_yaml["multi_country_sync"] = True
            
            # Si no tiene lista de países, usar todos por defecto
            if not cfg_yaml.get("countries_to_process"):
                cfg_yaml["countries_to_process"] = ["gt", "hn", "sv", "ni", "pe", "ec", "pr", "jm"]
                logger.info("📍 Usando lista de países por defecto: todos")
        
        # Ahora SIEMPRE será multi-país
        return process_multi_country_yaml(yml_file, cfg_yaml)
            
    except Exception as e:
        logger.exception("❌ Error sincronizando %s: %s", yml_file.name, str(e))
        return None

# COMMAND ----------
# ┌─────────────────────────────────────────────────────────────┐
# │ 4. Ejecución principal                                      │
# └─────────────────────────────────────────────────────────────┘

logger.info("🚀 Iniciando procesamiento con %d workers", MAX_WORKERS)

if MAX_WORKERS == 1:
    # Modo secuencial
    for yml_file in yml_paths:
        process_single_yaml(yml_file)
else:
    # Modo paralelo (pero cada YAML multi-país procesa países secuencialmente)
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(process_single_yaml, yml_file): yml_file 
                  for yml_file in yml_paths}
        
        for future in as_completed(futures):
            yml_file = futures[future]
            try:
                result = future.result()
                if result is not None:
                    logger.info("✅ Completado: %s (%s registros)", 
                              yml_file.name, f"{result:,}" if result > 0 else "0")
            except Exception as e:
                logger.exception("❌ Error en %s: %s", yml_file.name, e)

logger.info("")
logger.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
logger.info("✅ Ejecución Couchbase-Sync finalizada")
logger.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
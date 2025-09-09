# Databricks notebook source

# ------------------------------------------------------------------------------
# Mongo → Delta Sync Launcher
# Este notebook ejecuta la sincronización de colecciones Mongo configuradas
# mediante archivos YAML hacia tablas Delta Lake. Usa parámetros definidos
# por widgets o por valores por defecto del entorno (daily / hourly).
# ------------------------------------------------------------------------------

# COMMAND ----------
import glob
from pathlib import Path
from pprint import pprint

from omegaconf import OmegaConf as oc

from src.project import task_init
from src.utils.mongo_sync_engine import sync_mongo_collection_to_datalake
from src.utils.logging_config import get_logger

# ╔══════════════════════════════════════════════╗
# ║ 1. Setup inicial                             ║
# ╚══════════════════════════════════════════════╝

logger = get_logger("mongo_sync_driver")
spark, dbutils, conf, _ = task_init()

WIDGET_KEYS = ("env", "frequency", "yml_glob", "db_name", "collection_name")
for key in WIDGET_KEYS:
    dbutils.widgets.text(key, "")

ENV = dbutils.widgets.get("env") or conf.env
FREQUENCY = dbutils.widgets.get("frequency") or oc.select(conf, "mongo_sync.defaults.frequency")
YML_GLOB = dbutils.widgets.get("yml_glob") or oc.select(conf, "mongo_sync.defaults.yml_glob")
SINGLE_DB = dbutils.widgets.get("db_name") or ""
SINGLE_COLL = dbutils.widgets.get("collection_name") or ""

# COMMAND ----------
# ╔══════════════════════════════════════════════╗
# ║ 2. Localizar raíz repo y archivos YAML       ║
# ╚══════════════════════════════════════════════╝

repo_root = Path.cwd()
while repo_root != repo_root.parent and not (repo_root / "conf").exists():
    repo_root = repo_root.parent

root_yaml_path = repo_root / conf.mongo_sync.root_path / FREQUENCY

logger.info("🔎 Resolviendo YAMLs")
pprint({
    "repo_root": str(repo_root),
    "root_path": str(root_yaml_path),
    "yml_glob": YML_GLOB,
    "single_db": SINGLE_DB,
    "single_col": SINGLE_COLL,
})
logger.info("-" * 70)

if SINGLE_DB and SINGLE_COLL:
    yml_paths = [root_yaml_path / SINGLE_DB / f"{SINGLE_COLL}.yml"]
    logger.info("→ Modo puntual: %s / %s", SINGLE_DB, SINGLE_COLL)
else:
    pattern = str(root_yaml_path / YML_GLOB)
    yml_paths = [Path(p) for p in glob.glob(pattern, recursive=True)]
    logger.info("→ Modo batch, patrón: %s", pattern)

if not yml_paths:
    logger.warning("⚠️ No se encontraron archivos YAML para procesar. Abortando ejecución.")
    dbutils.notebook.exit("No YAML files found – aborting run.")

logger.info("Se procesarán %d archivos YAML", len(yml_paths))
for path in yml_paths:
    logger.info("  · %s", path.relative_to(repo_root))
logger.info("-" * 70)

# COMMAND ----------
# ╔══════════════════════════════════════════════╗
# ║ 3. Ejecución principal                       ║
# ╚══════════════════════════════════════════════╝

for yml_file in yml_paths:
    raw_cfg = oc.load(str(yml_file))
    cfg_yaml = oc.merge(oc.create({"env": ENV}), raw_cfg)

    if not (cfg_yaml.get("enabled", True) and cfg_yaml.get("frequency") == FREQUENCY):
        logger.info("⏭️  Saltando %s: no está habilitado o no corresponde frecuencia", yml_file.name)
        continue

    try:
        sync_mongo_collection_to_datalake(spark, conf, cfg_yaml, ENV)
    except Exception as e:
        logger.exception("❌ Error sincronizando %s: %s", yml_file.name, str(e))

logger.info("✅ Ejecución Mongo-Sync finalizada")

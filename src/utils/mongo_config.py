from __future__ import annotations
from typing import Optional, Union

import pyspark.sql.types as T
from omegaconf import DictConfig, ListConfig, OmegaConf

from pycolines.core.utils.catalogs import get_current_conf
from src.utils.logging_config import get_logger

logger = get_logger(__name__)
REQUIRED_SCHEMA_KEYS = {'name', 'type'}


def append_env_suffix_if_needed(db: str, env: str) -> str:
    """
    Añade '-digital' automáticamente cuando la BD **no** lo trae
    y el entorno NO es prd.
    """
    return f"{db}-digital" if env != "prd" and not db.endswith("-digital") else db


def validate_schema(schema_fields: list[dict]):
    for field in schema_fields:
        if not REQUIRED_SCHEMA_KEYS.issubset(field.keys()):
            missing = REQUIRED_SCHEMA_KEYS - set(field.keys())
            logger.error("❌ Esquema inválido: falta %s en campo %s", missing, field)
            raise ValueError(f"Esquema inválido en campo {field}")
    logger.info("✅ Esquema validado exitosamente.")


def load_mongo_schema_from_yaml(db: str, collection: str
                         ) -> Union[T.StructType, None]:
    """
    El esquema se carga desde conf.yaml según el grupo y nombre, se valida y se convierte a StructType
    """

    cfg = get_current_conf()
    env = cfg.env
    db = append_env_suffix_if_needed(db, env)
    root = ensure_dict_config(getattr(cfg, "params", cfg))

    node = OmegaConf.select(
        root, f"mongo.schema.{db}.{collection}".replace("-", "_"), default=None
    )

    if node is None:
        mapped = OmegaConf.select(root, f"mappings.mongo.{db}", default=db)
        node = OmegaConf.select(
            root, f"mongo.schema.{mapped}.{collection}".replace("-", "_"), default=None
        )

    if node is None:
        logger.warning("⚠️  No se encontró esquema para %s.%s", db, collection)
        return None

    if not isinstance(node, (DictConfig, ListConfig)):
        node = OmegaConf.create(node)

    fields = OmegaConf.to_container(node, resolve=True)
    validate_schema(fields)

    return T.StructType.fromJson({"type": "struct", "fields": fields})


def get_index_from_conf(db: str, collection: str) -> Optional[dict]:
    cfg = get_current_conf()
    env = cfg.env
    db = append_env_suffix_if_needed(db, env)
    root = ensure_dict_config(getattr(cfg, "params", cfg))

    idx = OmegaConf.select(
        root, f"mongo.index.{db}.{collection}".replace("-", "_"), default=None
    )

    if idx is None:
        mapped = OmegaConf.select(root, f"mappings.mongo.{db}", default=db)
        idx = OmegaConf.select(
            root, f"mongo.index.{mapped}.{collection}".replace("-", "_"), default=None
        )

    if idx and not isinstance(idx, (DictConfig, ListConfig)):
        idx = OmegaConf.create(idx)

    return OmegaConf.to_container(idx, resolve=True) if idx else None


def ensure_dict_config(cfg) -> DictConfig:
    """Devuelve siempre un DictConfig con resolve=True."""
    if isinstance(cfg, DictConfig):
        return cfg
    if hasattr(cfg, "to_dict"):
        return OmegaConf.create(cfg.to_dict())
    if isinstance(cfg, dict):
        return OmegaConf.create(cfg)
        # última defensa: envolvemos cualquier escalar en un mapping dummy
    return OmegaConf.create({"value": cfg})

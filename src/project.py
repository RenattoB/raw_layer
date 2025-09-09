#!pip install git+https://${GITHUB_TOKEN}@github.com/pycolines.git@core-v0.1
#!pip install git+https://${GITHUB_TOKEN}@github.com/pycoritas.git@v0.1
import os

from functools import partial
from pathlib import Path
from typing import Optional, Tuple
from typing import Optional

from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession
from pycolines.core.catalogs import ConfigCatalog, DocsCatalog
from pycolines.core.databricks.notebook import (
    task_setup,
    env_setup
)

ENV_OS_KEY = "ENV"
ENV_PARAMS_KEY = "env"
ENV_DEFAULT_VALUE = "dev"

STORAGE_ACCOUNT_NAME = "dls0dat0data0lake0prd"

DEFAULT_CLI_PARAMS = lambda: {
    "env": os.environ.get(ENV_OS_KEY, ENV_DEFAULT_VALUE),
    "country_cd": "gt",
}

project_path = Path(__file__).parent.parent
print(f"Setting up project PycolinesCatalogs from root path: {project_path}")
print(os.listdir(project_path))


def task_init(
    notification_fail: Optional[str] = None,
    docs_remote: Optional[str] = None,
) -> Tuple[SparkSession, DBUtils, ConfigCatalog, DocsCatalog]:
    """
    Function to set up capullo databricks notebook/script.
    Will handle:
    -sparkSession init
    -dbutils init
    -ConfigCatalog
    -Failure notification setup.
    -DocsCatalog

    And return
    -initialized SparkSession
    -initialized DButils
    -ConfigCatalog
    -DocsCatalog
    """

    ## pycolines catalogs params
    config_catalog_params = {
        "parent_path": f"{project_path}/conf",
        "params_pattern": "**/*",
    }

    docs_catalog_params = {
        "parent_path": f"{project_path}/docs",
        "remote": docs_remote
        if docs_remote
        else "git@github.com:data-docs.git",
    }

    spark, dbutils, conf, docs = task_setup(
        config_catalog_params=config_catalog_params,
        docs_catalog_params=docs_catalog_params,
        default_cli_params=DEFAULT_CLI_PARAMS(),
        after_params_parsing_hook=partial(
            env_setup,
            env_params_key=ENV_PARAMS_KEY,
            env_os_key=ENV_OS_KEY,
        ),
    )

    # notebook_notification_setup(
    #     notification_fail if notification_fail else conf.notification.fail,
    #     send_notification,
    # )

    return spark, dbutils, conf, docs
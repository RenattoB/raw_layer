# mongo_adapter.py
from src.utils.mongo_config import load_mongo_schema_from_yaml, get_index_from_conf
from pycoritas.connectors.mongo_db import read_df_from_mongo

def read_mongo_with_schema_and_pipeline(db_name, coll_name, uri, schema_group, schema_name, pipeline=None):
    schema = load_mongo_schema_from_yaml(schema_group, schema_name)
    return read_df_from_mongo(
        db_name=db_name,
        collection=coll_name,
        uri=uri,
        schema=schema,
        pipeline=pipeline
    )

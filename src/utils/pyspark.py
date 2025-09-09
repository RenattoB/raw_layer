import pyspark.sql.functions as F
from pyspark.sql import DataFrame

def apply_column(
    c: dict,
) -> dict:
    return F.expr(c['expr']).cast(c['type']).alias(c['name'])

def apply_additional_columns(
    df: DataFrame,
    additional_columns: list[dict],
    overwrite_columns: bool = True,
) -> DataFrame:
    """
    Helper function to add/overwrite
    columns given a list of definitions.
    Definition structure must be like:
    - name: {name}
      type: {type}
      expr: {expr_to_be_evaluated}

    Will overwrite columns already 
    present in df by default, else
    will ignore them.
    """
    
    columns_to_overwrite = {
        c['name']:c
        for c in 
        additional_columns
        if c['name'] in list(df.columns)
    }
    
    df = df.select(
        "*",
        *[
            apply_column(c)
            for c
            in additional_columns
            # excluding columns to overwrite
            # from initial additions
            if c['name'] not in columns_to_overwrite
        ]
    )
    if columns_to_overwrite and overwrite_columns:
        # additional df projection
        # only if there are columns
        # to overwrite
        df = df.select(*[
            (
                c 
                if c not in columns_to_overwrite 
                else apply_column(columns_to_overwrite[c])
            )
            for c
            in list(df.columns)
        ])

    return df
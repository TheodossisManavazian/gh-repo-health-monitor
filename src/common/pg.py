"""Writing Spark DataFrames to Postgres as idempotent upserts.

Spark's JDBC writer can only append or overwrite, so: write to a staging table, then in ONE transaction run
INSERT ... ON CONFLICT DO UPDATE from the staging table and drop it. Writing the same data twice leaves the
tables unchanged, and the full value is always written (never deltas).
"""

import psycopg
from psycopg import sql
from pyspark.sql import DataFrame

from src.common.settings import load_settings


def jdbc_options(table: str) -> dict[str, str]:
    s = load_settings()
    return {
        "url": s.jdbc_url,
        "dbtable": table,
        "user": s.pg_user,
        "password": s.pg_password,
        "driver": "org.postgresql.Driver",
    }


def upsert(df: DataFrame, table: str, keys: list[str], touch_updated_at: bool = False) -> int:
    """Upsert `df` into `table` on `keys`. Returns the number of rows written. Columns must exist in the table."""
    count = df.count()
    if count == 0:
        return 0

    stage = f"_stage_{table}"
    df.write.format("jdbc").options(**jdbc_options(stage)).mode("overwrite").save()

    cols = df.columns
    value_cols = [c for c in cols if c not in keys]
    assignments = [sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in value_cols]
    if touch_updated_at:
        assignments.append(sql.SQL("updated_at = now()"))
    if not assignments:
        action = sql.SQL("DO NOTHING")
    else:
        action = sql.SQL("DO UPDATE SET {}").format(sql.SQL(", ").join(assignments))

    statement = sql.SQL("INSERT INTO {t} ({cols}) SELECT {cols} FROM {stage} ON CONFLICT ({keys}) {action}").format(
        t=sql.Identifier(table),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in cols),
        stage=sql.Identifier(stage),
        keys=sql.SQL(", ").join(sql.Identifier(k) for k in keys),
        action=action,
    )
    with psycopg.connect(load_settings().psycopg_conninfo) as conn:  # one transaction
        conn.execute(statement)
        conn.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(stage)))
    return count

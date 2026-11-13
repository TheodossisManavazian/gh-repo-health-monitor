"""Smoke test: can Spark write to and read from Postgres over JDBC? Run with `make smoke-pg`."""

import psycopg

from src.common.settings import load_settings
from src.common.spark import build_spark

TABLE = "_smoke_spark"


def main() -> None:
    s = load_settings()
    spark = build_spark("smoke-pg")
    jdbc = {
        "url": s.jdbc_url,
        "user": s.pg_user,
        "password": s.pg_password,
        "driver": "org.postgresql.Driver",
    }
    try:
        df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "value"])
        df.write.format("jdbc").options(**jdbc).option("dbtable", TABLE).mode("overwrite").save()
        count = spark.read.format("jdbc").options(**jdbc).option("dbtable", TABLE).load().count()
        assert count == 3, f"expected 3 rows back from Postgres, got {count}"
        print(f"OK spark master={spark.sparkContext.master} wrote and read 3 rows via JDBC")
    finally:
        with psycopg.connect(s.psycopg_conninfo) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {TABLE}")
        spark.stop()


if __name__ == "__main__":
    main()

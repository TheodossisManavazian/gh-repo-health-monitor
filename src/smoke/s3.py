"""Smoke test: can Spark (driver AND executors) write to and read from our S3 bucket? Run with `make smoke-s3`.

Writes a tiny dataset under s3a://<bucket>/_smoke/, reads it back, then deletes it.
"""

import uuid

from src.common.settings import load_settings
from src.common.spark import build_spark


def main() -> None:
    s = load_settings()
    spark = build_spark("smoke-s3")
    path = s.s3a_uri(f"_smoke/{uuid.uuid4().hex}")
    try:
        spark.range(1000).repartition(4).write.mode("overwrite").parquet(path)
        count = spark.read.parquet(path).count()
        assert count == 1000, f"expected 1000 rows back from S3, got {count}"
        print(f"OK spark master={spark.sparkContext.master} wrote and read 1000 rows via {path}")
    finally:
        jvm = spark._jvm
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
        fs.delete(hadoop_path, True)
        spark.stop()


if __name__ == "__main__":
    main()

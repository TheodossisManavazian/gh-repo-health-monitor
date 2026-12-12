"""Builds a SparkSession wired for our S3 bucket and UTC time. Every Spark job should start from here."""

import os

from src.common.settings import load_settings


def build_spark(app_name: str, master: str | None = None):
    from pyspark.sql import SparkSession

    s = load_settings()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master or s.spark_master_url)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint.region", s.aws_region)
    )

    # Credentials go in through Spark config so executors on other containers get them too.
    # Session credentials (SSO / `aws login`) carry a token, plain IAM user keys do not.
    key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY")
    token = os.environ.get("AWS_SESSION_TOKEN")
    if key and secret:
        builder = builder.config("spark.hadoop.fs.s3a.access.key", key).config(
            "spark.hadoop.fs.s3a.secret.key", secret
        )
        if token:
            builder = builder.config("spark.hadoop.fs.s3a.session.token", token).config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
        else:
            builder = builder.config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
    elif os.environ.get("AWS_CONFIG_FILE", "").endswith("aws-process.ini"):
        # local-mode jobs with the host's ~/.aws mounted: the SDK asks src/common/aws_process.py again on expiry
        builder = builder.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider",
        )
    return builder.getOrCreate()

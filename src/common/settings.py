"""Central place for configuration. Everything comes from environment variables (see .env.example)."""

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value else default


@dataclass(frozen=True)
class Settings:
    aws_region: str
    s3_bucket: str
    s3_raw_prefix: str
    s3_commits_prefix: str
    s3_checkpoint_prefix: str
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    spark_master_url: str
    # A repo-week with fewer qualifying actions than this is labeled low volume on the dashboard.
    low_volume_min_actions: int = 10
    # Streaming: events older than (newest event time - lateness) are dropped, and an open issue / PR is tracked for
    # a first response for this many days after its week ends. Provisional values until the feasibility study.
    stream_lateness: str = "1 hour"
    response_horizon_days: int = 30

    def s3a_uri(self, prefix: str = "") -> str:
        """s3a:// address Spark uses to reach the bucket."""
        return f"s3a://{self.s3_bucket}/{prefix}"

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_db}"

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg://{self.pg_user}:{self.pg_password}"
            f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
        )

    @property
    def psycopg_conninfo(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )


def load_settings() -> Settings:
    return Settings(
        aws_region=_env("AWS_REGION", "us-east-1"),
        s3_bucket=_env("S3_BUCKET", "bigdata-gh-health-c54ygc"),
        s3_raw_prefix=_env("S3_RAW_PREFIX", "raw/"),
        s3_commits_prefix=_env("S3_COMMITS_PREFIX", "commits/"),
        s3_checkpoint_prefix=_env("S3_CHECKPOINT_PREFIX", "checkpoints/"),
        pg_host=_env("POSTGRES_HOST", "localhost"),
        pg_port=int(_env("POSTGRES_PORT", "5432")),
        pg_db=_env("POSTGRES_DB", "ghhealth"),
        pg_user=_env("POSTGRES_USER", "ghhealth"),
        pg_password=_env("POSTGRES_PASSWORD", "ghhealth"),
        spark_master_url=_env("SPARK_MASTER_URL", "local[*]"),
        low_volume_min_actions=int(_env("LOW_VOLUME_MIN_ACTIONS", "10")),
        stream_lateness=_env("STREAM_LATENESS", "1 hour"),
        response_horizon_days=int(_env("RESPONSE_HORIZON_DAYS", "30")),
    )

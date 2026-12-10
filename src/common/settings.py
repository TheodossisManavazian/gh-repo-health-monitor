"""Central place for configuration, read from config/config.yaml (or the file named by GHH_CONFIG).

Precedence: environment variable (ENV_OVERRIDES below) > the YAML file. There are no defaults in code.
`${section.key}` inside a YAML string is replaced by the value at that path, after environment overrides.
"""

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

CONFIG_ENV = "GHH_CONFIG"
DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "config.yaml"

# Environment variable -> path in the YAML. Used by docker-compose and for one-off overrides.
ENV_OVERRIDES = {
    "AWS_REGION": "aws.region",
    "S3_BUCKET": "s3.bucket",
    "S3_RAW_PREFIX": "s3.raw_prefix",
    "S3_COMMITS_PREFIX": "s3.commits_prefix",
    "S3_CHECKPOINT_PREFIX": "s3.checkpoint_prefix",
    "S3_EVENTS_PREFIX": "s3.events_prefix",
    "POSTGRES_HOST": "postgres.host",
    "POSTGRES_PORT": "postgres.port",
    "POSTGRES_DB": "postgres.db",
    "POSTGRES_USER": "postgres.user",
    "POSTGRES_PASSWORD": "postgres.password",
    "SPARK_MASTER_URL": "spark.master_url",
    "LOW_VOLUME_MIN_ACTIONS": "metrics.low_volume_min_actions",
    "STREAM_LATENESS": "streaming.lateness",
    "RESPONSE_HORIZON_DAYS": "streaming.response_horizon_days",
    "KAFKA_BOOTSTRAP_SERVERS": "kafka.bootstrap_servers",
    "REPLAY_INPUT_BASE": "replay.input_base",
    "REPLAY_ANCHOR": "replay.anchor",
    "REPLAY_END": "replay.end",
    "REPLAY_SECONDS_PER_HOUR": "replay.seconds_per_hour",
}

_REF = re.compile(r"\$\{([^}]+)\}")


def _get(tree: dict, path: str):
    node = tree
    for part in path.split("."):
        node = node[part]
    return node


def _set(tree: dict, path: str, value) -> None:
    *parents, leaf = path.split(".")
    node = tree
    for part in parents:
        node = node[part]
    node[leaf] = value


def _apply_env(tree: dict) -> None:
    for name, path in ENV_OVERRIDES.items():
        value = os.environ.get(name)
        if not value:
            continue
        current = _get(tree, path)
        _set(tree, path, type(current)(value) if isinstance(current, (int, float)) else value)


def _resolve(value, tree: dict, trail: tuple = ()):
    if isinstance(value, dict):
        return {k: _resolve(v, tree, trail) for k, v in value.items()}
    if not isinstance(value, str):
        return value

    def lookup(match: re.Match) -> str:
        path = match.group(1)
        if path in trail:
            raise ValueError(f"circular reference in config: {' -> '.join((*trail, path))}")
        return str(_resolve(_get(tree, path), tree, (*trail, path)))

    return _REF.sub(lookup, value)


def load_config(path: str | Path | None = None) -> dict:
    """The YAML as a nested dict with environment overrides applied and `${...}` references resolved."""
    path = Path(path or os.environ.get(CONFIG_ENV) or DEFAULT_CONFIG)
    if not path.is_file():
        raise FileNotFoundError(f"config file not found: {path} (set {CONFIG_ENV} to use another location)")
    tree = yaml.safe_load(path.read_text())
    _apply_env(tree)
    return _resolve(tree, tree)


@dataclass(frozen=True)
class Settings:
    aws_region: str
    s3_bucket: str
    s3_raw_prefix: str
    s3_commits_prefix: str
    s3_checkpoint_prefix: str
    s3_events_prefix: str
    s3_cohort_key: str
    raw_uri: str
    events_uri: str
    cohort_uri: str
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    spark_master_url: str
    gharchive_url: str
    ingest_workers: int
    ingest_retries: int
    ingest_connect_timeout: int
    ingest_read_timeout: int
    # A repo-week with fewer qualifying actions than this is labeled low volume on the dashboard.
    low_volume_min_actions: int
    # Streaming: events older than (newest event time - lateness) are dropped, and an open issue / PR is tracked for
    # a first response for this many days after its week ends.
    stream_lateness: str
    response_horizon_days: int
    stream_max_files_per_trigger: int
    stream_trigger_seconds: int
    stream_shuffle_partitions: int
    stream_checkpoint_uri: str
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_partitions: int
    replay_seconds_per_hour: float
    replay_input_base: str
    replay_anchor: str
    replay_end: str
    replay_idle_seconds: float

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


def load_settings(path: str | Path | None = None) -> Settings:
    c = load_config(path)
    return Settings(
        aws_region=c["aws"]["region"],
        s3_bucket=c["s3"]["bucket"],
        s3_raw_prefix=c["s3"]["raw_prefix"],
        s3_commits_prefix=c["s3"]["commits_prefix"],
        s3_checkpoint_prefix=c["s3"]["checkpoint_prefix"],
        s3_events_prefix=c["s3"]["events_prefix"],
        s3_cohort_key=c["s3"]["cohort_key"],
        raw_uri=c["s3"]["raw_uri"],
        events_uri=c["s3"]["events_uri"],
        cohort_uri=c["s3"]["cohort_uri"],
        pg_host=c["postgres"]["host"],
        pg_port=int(c["postgres"]["port"]),
        pg_db=c["postgres"]["db"],
        pg_user=c["postgres"]["user"],
        pg_password=c["postgres"]["password"],
        spark_master_url=c["spark"]["master_url"],
        gharchive_url=c["ingest"]["source_url"],
        ingest_workers=int(c["ingest"]["workers"]),
        ingest_retries=int(c["ingest"]["retries"]),
        ingest_connect_timeout=int(c["ingest"]["connect_timeout_seconds"]),
        ingest_read_timeout=int(c["ingest"]["read_timeout_seconds"]),
        low_volume_min_actions=int(c["metrics"]["low_volume_min_actions"]),
        stream_lateness=c["streaming"]["lateness"],
        response_horizon_days=int(c["streaming"]["response_horizon_days"]),
        stream_max_files_per_trigger=int(c["streaming"]["max_files_per_trigger"]),
        stream_trigger_seconds=int(c["streaming"]["trigger_seconds"]),
        stream_shuffle_partitions=int(c["streaming"]["shuffle_partitions"]),
        stream_checkpoint_uri=c["streaming"]["checkpoint_uri"],
        kafka_bootstrap_servers=c["kafka"]["bootstrap_servers"],
        kafka_topic=c["kafka"]["topic"],
        kafka_partitions=int(c["kafka"]["partitions"]),
        replay_seconds_per_hour=float(c["replay"]["seconds_per_hour"]),
        replay_input_base=c["replay"]["input_base"],
        replay_anchor=str(c["replay"]["anchor"] or ""),
        replay_end=str(c["replay"]["end"] or ""),
        replay_idle_seconds=float(c["replay"]["idle_poll_seconds"]),
    )

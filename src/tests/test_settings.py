import pytest

from src.common.settings import ENV_OVERRIDES, load_config, load_settings


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in (*ENV_OVERRIDES, "GHH_CONFIG"):
        monkeypatch.delenv(name, raising=False)


def test_defaults_come_from_the_yaml():
    s = load_settings()
    assert s.pg_port == 5432
    assert s.aws_region == "us-east-1"
    assert s.jdbc_url == "jdbc:postgresql://localhost:5432/ghhealth"
    assert s.stream_max_files_per_trigger == 1
    assert s.response_horizon_days == 30


def test_composed_values_are_resolved():
    s = load_settings()
    assert s.raw_uri == f"s3a://{s.s3_bucket}/{s.s3_raw_prefix}"
    assert s.cohort_uri == f"s3a://{s.s3_bucket}/{s.s3_cohort_key}"
    assert s.stream_checkpoint_uri == f"s3a://{s.s3_bucket}/{s.s3_checkpoint_prefix}streaming/"


def test_env_overrides_apply_before_composition(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "postgres")
    monkeypatch.setenv("S3_BUCKET", "my-bucket")
    monkeypatch.setenv("RESPONSE_HORIZON_DAYS", "14")
    s = load_settings()
    assert s.jdbc_url == "jdbc:postgresql://postgres:5432/ghhealth"
    assert s.s3a_uri("raw/") == "s3a://my-bucket/raw/"
    assert s.raw_uri == "s3a://my-bucket/raw/"
    assert s.response_horizon_days == 14 and isinstance(s.response_horizon_days, int)


def test_empty_env_value_is_ignored(monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "")
    assert load_settings().s3_bucket == load_config()["s3"]["bucket"]


def test_custom_file_via_env(tmp_path, monkeypatch):
    path = tmp_path / "other.yaml"
    path.write_text(load_config.__globals__["DEFAULT_CONFIG"].read_text().replace("workers: 4", "workers: 9"))
    monkeypatch.setenv("GHH_CONFIG", str(path))
    assert load_settings().ingest_workers == 9


def test_missing_file_is_a_clear_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="config file not found"):
        load_config(tmp_path / "nope.yaml")


def test_circular_reference_is_rejected(tmp_path):
    path = tmp_path / "loop.yaml"
    path.write_text("a:\n  x: ${a.y}\n  y: ${a.x}\n")
    with pytest.raises(ValueError, match="circular"):
        load_config(path)

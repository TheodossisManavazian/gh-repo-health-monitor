from src.common.settings import load_settings


def test_defaults(monkeypatch):
    for name in ("POSTGRES_HOST", "POSTGRES_PORT", "S3_BUCKET", "AWS_REGION"):
        monkeypatch.delenv(name, raising=False)
    s = load_settings()
    assert s.pg_port == 5432
    assert s.aws_region == "us-east-1"
    assert s.jdbc_url == "jdbc:postgresql://localhost:5432/ghhealth"


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "postgres")
    monkeypatch.setenv("S3_BUCKET", "my-bucket")
    s = load_settings()
    assert s.jdbc_url == "jdbc:postgresql://postgres:5432/ghhealth"
    assert s.s3a_uri("raw/") == "s3a://my-bucket/raw/"

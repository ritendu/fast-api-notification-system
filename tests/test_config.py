# tests/test_config.py
from app.config import Settings

def test_settings_load_from_env(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://u:p@localhost/db")
    monkeypatch.setenv("SERVICE_API_TOKENS", '["tok-a","tok-b"]')
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("SNS_TOPIC_ARN", "arn:aws:sns:us-east-1:1:notifications")
    s = Settings()
    assert s.database_url.startswith("postgresql+psycopg")
    assert "tok-a" in s.service_api_tokens
    assert s.aws_region == "us-east-1"

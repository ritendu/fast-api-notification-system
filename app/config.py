# app/config.py
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "dev"
    database_url: str = "postgresql+psycopg://postgres:postgres@localhost:5432/notifications"
    service_api_tokens: list[str] = []
    aws_region: str = "us-east-1"
    sns_topic_arn: str = ""
    queue_urls: dict[str, str] = {}
    dlq_urls: dict[str, str] = {}
    ses_from: str = "no-reply@example.com"
    twilio_account_sid: str = ""
    twilio_auth_token: str = ""
    twilio_from: str = ""
    fcm_credentials_json: str = ""

@lru_cache
def get_settings() -> Settings:
    return Settings()

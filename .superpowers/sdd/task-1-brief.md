### Task 1: Project scaffolding & configuration

**Files:**
- Create: `pyproject.toml`, `app/__init__.py`, `app/config.py`, `tests/__init__.py`, `tests/test_config.py`, `.gitignore`

**Interfaces:**
- Consumes: nothing.
- Produces: `app.config.Settings` (pydantic-settings) with fields `database_url: str`, `service_api_tokens: list[str]`, `sns_topic_arn: str`, `aws_region: str`, `queue_urls: dict[str, str]`, `dlq_urls: dict[str, str]`, `twilio_account_sid: str`, `twilio_auth_token: str`, `twilio_from: str`, `ses_from: str`, `fcm_credentials_json: str`, `env: str = "dev"`. Helper `get_settings() -> Settings` (cached).

- [ ] **Step 1: Write the failing test**

```python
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'app.config'`

- [ ] **Step 3: Write `pyproject.toml`**

```toml
[project]
name = "fast-api-notification"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
  "fastapi>=0.110",
  "uvicorn[standard]>=0.29",
  "pydantic>=2.6",
  "pydantic-settings>=2.2",
  "sqlalchemy>=2.0",
  "psycopg[binary]>=3.1",
  "alembic>=1.13",
  "boto3>=1.34",
  "twilio>=9.0",
  "jinja2>=3.1",
  "structlog>=24.1",
  "httpx>=0.27",
]

[project.optional-dependencies]
dev = ["pytest>=8.0", "pytest-asyncio>=0.23", "moto[sqs,sns,ses]>=5.0", "anyio>=4.0"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
```

- [ ] **Step 4: Write `app/config.py`**

```python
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
```

Create empty `app/__init__.py`, `tests/__init__.py`, and a `.gitignore` containing `.env`, `__pycache__/`, `*.pyc`, `.venv/`.

- [ ] **Step 5: Run test to verify it passes**

Run: `pip install -e ".[dev]" && pytest tests/test_config.py -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml app tests .gitignore
git commit -m "feat: project scaffolding and settings"
```

---


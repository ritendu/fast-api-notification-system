### Task 1: Project scaffolding & configuration

**Files:**
- Create: `pyproject.toml`, `app/__init__.py`, `app/config.py`, `.gitignore`

**Interfaces:**
- Consumes: nothing.
- Produces: `app.config.Settings` (pydantic-settings) with fields `env: str = "dev"`, `database_url: str`, `service_api_tokens: list[str]`, `aws_region: str`, `sns_topic_arn: str`, `queue_urls: dict[str, str]`, `dlq_urls: dict[str, str]`, `ses_from: str`, `twilio_account_sid: str`, `twilio_auth_token: str`, `twilio_from: str`, `fcm_credentials_json: str`. Helper `get_settings() -> Settings` (cached).

- [ ] **Step 1: Write `pyproject.toml`**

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
```

- [ ] **Step 2: Write `app/config.py`**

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

Create empty `app/__init__.py`, and a `.gitignore` containing `.env`, `__pycache__/`, `*.pyc`, `.venv/`.

- [ ] **Step 3: Install deps & smoke check**

Run: `uv sync` (creates `.venv` + `uv.lock`), then:
`uv run python -c "from app.config import get_settings; s=get_settings(); print(s.aws_region, s.env)"`
Expected: prints `us-east-1 dev` with no error.

- [ ] **Step 4: Commit**

```bash
git add pyproject.toml uv.lock app .gitignore
git commit -m "feat: project scaffolding and settings"
```

---


# app/templates_engine.py
import json
from pathlib import Path
from jinja2 import Template


class TemplateNotFound(Exception): ...


class TemplateEngine:
    def __init__(self, root: str = "templates"):
        self._root = Path(root)

    def render(self, channel: str, template_id: str, version: int, data: dict) -> dict:
        path = self._root / channel / template_id / f"{version}.json"
        if not path.exists():
            raise TemplateNotFound(f"{channel}/{template_id}/{version}")
        spec = json.loads(path.read_text())
        return {k: Template(v).render(**data) for k, v in spec.items()}

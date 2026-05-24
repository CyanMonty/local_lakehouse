from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yaml


@dataclass(frozen=True)
class SourceConfig:
    name: str
    url: str
    format: str
    bronze_path: str
    silver_table: str
    gold_view: str
    gold_sql: str | None = None
    file_name: str | None = None

    @property
    def normalized_format(self) -> str:
        return self.format.lower().strip()

    def resolved_file_name(self) -> str:
        if self.file_name:
            return self.file_name
        parsed = urlparse(self.url)
        candidate = Path(parsed.path).name
        if candidate:
            return candidate
        return f"{self.name}.{self.normalized_format}"


def _source_from_dict(payload: dict[str, Any]) -> SourceConfig:
    required = [
        "name",
        "url",
        "format",
        "bronze_path",
        "silver_table",
        "gold_view",
    ]
    missing = [key for key in required if key not in payload or payload[key] in ("", None)]
    if missing:
        raise ValueError(f"Source config is missing required keys: {', '.join(missing)}")
    return SourceConfig(
        name=str(payload["name"]),
        url=str(payload["url"]),
        format=str(payload["format"]),
        bronze_path=str(payload["bronze_path"]),
        silver_table=str(payload["silver_table"]),
        gold_view=str(payload["gold_view"]),
        gold_sql=payload.get("gold_sql"),
        file_name=payload.get("file_name"),
    )


def load_sources_config(path: Path) -> list[SourceConfig]:
    with path.open("r", encoding="utf-8") as handle:
        loaded = yaml.safe_load(handle) or {}
    sources = loaded.get("sources", [])
    if not isinstance(sources, list):
        raise ValueError("'sources' must be a list in yaml config")
    return [_source_from_dict(source) for source in sources]

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from urllib.request import urlopen

from .config import SourceConfig


@dataclass(frozen=True)
class IngestedAsset:
    source: SourceConfig
    bronze_file: Path
    appended_rows: int


class SourceDataReader:
    def read(self, source: SourceConfig) -> bytes:
        with urlopen(source.url) as response:
            return response.read()


class BronzeDataWriter:
    _line_incremental_formats = {"csv", "jsonl", "ndjson"}

    def __init__(self, bronze_root: Path) -> None:
        self.bronze_root = bronze_root
        self.bronze_root.mkdir(parents=True, exist_ok=True)

    def _destination_for(self, source: SourceConfig) -> Path:
        destination_dir = self.bronze_root / source.bronze_path
        destination_dir.mkdir(parents=True, exist_ok=True)
        return destination_dir / source.resolved_file_name()

    @staticmethod
    def _line_count(lines: list[str], source_format: str) -> int:
        if source_format == "csv":
            return max(len(lines) - 1, 0)
        return len(lines)

    def _append_only_changed_lines(
        self, destination_file: Path, payload: bytes, source_format: str
    ) -> int:
        incoming_text = payload.decode("utf-8")
        incoming_lines = incoming_text.splitlines()
        if not destination_file.exists():
            destination_file.write_text(incoming_text, encoding="utf-8")
            return self._line_count(incoming_lines, source_format)

        existing_text = destination_file.read_text(encoding="utf-8")
        existing_lines = existing_text.splitlines()
        existing_set = set(existing_lines)

        if source_format == "csv" and incoming_lines:
            header = incoming_lines[0]
            if not existing_lines:
                existing_lines.append(header)
                existing_set.add(header)
                destination_file.write_text(header + "\n", encoding="utf-8")
            rows = incoming_lines[1:]
        else:
            rows = incoming_lines

        new_rows = [row for row in rows if row and row not in existing_set]
        if not new_rows:
            return 0

        with destination_file.open("a", encoding="utf-8") as handle:
            if existing_text and not existing_text.endswith("\n"):
                handle.write("\n")
            handle.write("\n".join(new_rows))
            handle.write("\n")
        return len(new_rows)

    def write(self, source: SourceConfig, payload: bytes) -> tuple[Path, int]:
        destination_file = self._destination_for(source)
        source_format = source.normalized_format
        if source_format in self._line_incremental_formats:
            appended_rows = self._append_only_changed_lines(destination_file, payload, source_format)
            return destination_file, appended_rows

        if destination_file.exists() and destination_file.read_bytes() == payload:
            return destination_file, 0

        destination_file.write_bytes(payload)
        return destination_file, 1


class SourceAgnosticPipeline:
    def __init__(
        self,
        root_path: Path,
        reader: SourceDataReader | None = None,
        writer: BronzeDataWriter | None = None,
    ) -> None:
        self.root_path = root_path
        self.bronze_path = root_path / "bronze"
        self.silver_path = root_path / "silver"
        self.gold_path = root_path / "gold"
        self.bronze_path.mkdir(parents=True, exist_ok=True)
        self.silver_path.mkdir(parents=True, exist_ok=True)
        self.gold_path.mkdir(parents=True, exist_ok=True)
        self.reader = reader or SourceDataReader()
        self.writer = writer or BronzeDataWriter(self.bronze_path)

    def run_bronze(self, sources: list[SourceConfig]) -> list[IngestedAsset]:
        assets: list[IngestedAsset] = []
        for source in sources:
            payload = self.reader.read(source)
            destination_file, appended_rows = self.writer.write(source, payload)
            assets.append(
                IngestedAsset(source=source, bronze_file=destination_file, appended_rows=appended_rows)
            )
        return assets

    @staticmethod
    def read_bronze_with_pyspark(spark: object, source: SourceConfig, bronze_file: Path) -> object:
        reader = getattr(spark, "read")
        fmt = source.normalized_format
        if fmt in {"jsonl", "ndjson"}:
            fmt = "json"
        return reader.format(fmt).load(str(bronze_file))

    @staticmethod
    def register_dlt_silver_table(source: SourceConfig):
        try:
            import dlt  # type: ignore
        except ImportError:
            return None
        return dlt.table(name=source.name)

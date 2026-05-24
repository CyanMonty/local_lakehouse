from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from urllib.request import urlopen

from .config import SourceConfig


@dataclass(frozen=True)
class IngestedAsset:
    source: SourceConfig
    bronze_file: Path


def duckdb_scan_sql(source_format: str, file_path: Path) -> str:
    fmt = source_format.lower().strip()
    if fmt == "csv":
        return f"read_csv_auto('{file_path.as_posix()}')"
    if fmt in {"json", "jsonl", "ndjson"}:
        return f"read_json_auto('{file_path.as_posix()}')"
    if fmt == "parquet":
        return f"read_parquet('{file_path.as_posix()}')"
    raise ValueError(f"Unsupported format for duckdb ingestion: {source_format}")


class SourceAgnosticPipeline:
    def __init__(self, root_path: Path) -> None:
        self.root_path = root_path
        self.bronze_path = root_path / "bronze"
        self.silver_path = root_path / "silver"
        self.gold_path = root_path / "gold"
        self.bronze_path.mkdir(parents=True, exist_ok=True)
        self.silver_path.mkdir(parents=True, exist_ok=True)
        self.gold_path.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _silver_table_name(source: SourceConfig) -> str:
        return source.name

    @staticmethod
    def _gold_view_name(source: SourceConfig) -> str:
        return f"{source.name}_gold"

    def run_bronze(self, sources: list[SourceConfig]) -> list[IngestedAsset]:
        assets: list[IngestedAsset] = []
        for source in sources:
            destination_dir = self.bronze_path / source.bronze_path
            destination_dir.mkdir(parents=True, exist_ok=True)
            destination_file = destination_dir / source.resolved_file_name()
            with urlopen(source.url) as response:
                destination_file.write_bytes(response.read())
            assets.append(IngestedAsset(source=source, bronze_file=destination_file))
        return assets

    def run_silver(self, assets: list[IngestedAsset], db_name: str = "silver.duckdb") -> Path:
        try:
            import duckdb  # type: ignore
        except ImportError as exc:
            raise RuntimeError("duckdb is required for silver layer processing") from exc

        db_path = self.silver_path / db_name
        conn = duckdb.connect(str(db_path))
        try:
            for asset in assets:
                query = duckdb_scan_sql(asset.source.normalized_format, asset.bronze_file)
                silver_table = self._silver_table_name(asset.source)
                conn.execute(
                    f"CREATE OR REPLACE TABLE {silver_table} AS "
                    f"SELECT * FROM {query}"
                )
        finally:
            conn.close()
        return db_path

    def run_gold(self, sources: list[SourceConfig], db_name: str = "silver.duckdb") -> None:
        try:
            import duckdb  # type: ignore
        except ImportError as exc:
            raise RuntimeError("duckdb is required for gold layer processing") from exc

        db_path = self.silver_path / db_name
        conn = duckdb.connect(str(db_path))
        try:
            for source in sources:
                silver_table = self._silver_table_name(source)
                gold_view = self._gold_view_name(source)
                conn.execute(f"CREATE OR REPLACE VIEW {gold_view} AS SELECT * FROM {silver_table}")
        finally:
            conn.close()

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

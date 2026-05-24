from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from lakehouse.config import SourceConfig
from lakehouse.pipeline import SourceAgnosticPipeline, duckdb_scan_sql


class PipelineTests(unittest.TestCase):
    def test_run_bronze_downloads_source_agnostically(self) -> None:
        with TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)
            source_file = temp_path / "source.csv"
            source_file.write_text("id,name\n1,alpha\n", encoding="utf-8")
            source = SourceConfig(
                name="test_source",
                url=source_file.as_uri(),
                format="csv",
                bronze_path="test/source",
                silver_table="test_source",
                gold_view="test_source_gold",
            )

            pipeline = SourceAgnosticPipeline(temp_path / "lakehouse")
            assets = pipeline.run_bronze([source])

            self.assertEqual(1, len(assets))
            self.assertTrue(assets[0].bronze_file.exists())
            self.assertEqual("id,name\n1,alpha\n", assets[0].bronze_file.read_text(encoding="utf-8"))

    def test_duckdb_scan_sql_for_supported_formats(self) -> None:
        path = Path("/tmp/sample.csv")
        self.assertIn("read_csv_auto", duckdb_scan_sql("csv", path))
        self.assertIn("read_json_auto", duckdb_scan_sql("jsonl", path))
        self.assertIn("read_parquet", duckdb_scan_sql("parquet", path))


if __name__ == "__main__":
    unittest.main()

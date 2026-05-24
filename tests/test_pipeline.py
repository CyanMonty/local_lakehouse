from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from lakehouse.config import SourceConfig
from lakehouse.pipeline import SourceAgnosticPipeline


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
            )

            pipeline = SourceAgnosticPipeline(temp_path / "lakehouse")
            assets = pipeline.run_bronze([source])

            self.assertEqual(1, len(assets))
            self.assertTrue(assets[0].bronze_file.exists())
            self.assertEqual(1, assets[0].appended_rows)
            self.assertEqual("id,name\n1,alpha\n", assets[0].bronze_file.read_text(encoding="utf-8"))

    def test_run_bronze_appends_only_changed_rows(self) -> None:
        with TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)
            source_file = temp_path / "source.csv"
            source_file.write_text("id,name\n1,alpha\n2,beta\n", encoding="utf-8")
            source = SourceConfig(
                name="test_source",
                url=source_file.as_uri(),
                format="csv",
                bronze_path="test/source",
            )

            pipeline = SourceAgnosticPipeline(temp_path / "lakehouse")
            first_assets = pipeline.run_bronze([source])
            source_file.write_text("id,name\n1,alpha\n2,beta\n3,gamma\n", encoding="utf-8")
            second_assets = pipeline.run_bronze([source])

            self.assertEqual(2, first_assets[0].appended_rows)
            self.assertEqual(1, second_assets[0].appended_rows)
            self.assertEqual(
                "id,name\n1,alpha\n2,beta\n3,gamma\n",
                second_assets[0].bronze_file.read_text(encoding="utf-8"),
            )


if __name__ == "__main__":
    unittest.main()

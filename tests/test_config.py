from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from lakehouse.config import load_sources_config


class ConfigTests(unittest.TestCase):
    def test_load_sources_config(self) -> None:
        yaml_text = """
sources:
  - name: unit_source
    url: https://example.com/data.csv
    format: csv
    bronze_path: unit/source
    silver_table: unit_source
    gold_view: unit_source_gold
"""
        with TemporaryDirectory() as temp_dir:
            config_path = Path(temp_dir) / "sources.yaml"
            config_path.write_text(yaml_text, encoding="utf-8")
            sources = load_sources_config(config_path)

        self.assertEqual(1, len(sources))
        self.assertEqual("unit_source", sources[0].name)
        self.assertEqual("data.csv", sources[0].resolved_file_name())


if __name__ == "__main__":
    unittest.main()

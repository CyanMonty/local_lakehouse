# local_lakehouse

Local lakehouse scaffolding with bronze/silver/gold layers and a YAML-driven, source-agnostic ingestion pattern.

## Layout

```text
configs/
  sources.yaml
data/
  bronze/
  silver/
  gold/
lakehouse/
  config.py
  pipeline.py
tests/
```

## Main tools

- **PySpark**: source-agnostic dataframe reads for bronze files
- **DLT**: optional table registration pattern per source
- **DuckDB**: local silver/gold transformations over bronze files

## Source configuration (YAML)

Add new sources in `/home/runner/work/local_lakehouse/local_lakehouse/configs/sources.yaml`.

```yaml
sources:
  - name: noaa_weather
    url: https://example.com/weather.csv
    format: csv
    bronze_path: weather/noaa
    silver_table: weather_noaa
    gold_view: weather_noaa_gold
    gold_sql: SELECT * FROM weather_noaa
```

## Usage

```bash
python -m unittest -q
```

```python
from pathlib import Path
from lakehouse.config import load_sources_config
from lakehouse.pipeline import SourceAgnosticPipeline

root = Path("/home/runner/work/local_lakehouse/local_lakehouse/data")
sources = load_sources_config(
    Path("/home/runner/work/local_lakehouse/local_lakehouse/configs/sources.yaml")
)
pipeline = SourceAgnosticPipeline(root)
assets = pipeline.run_bronze(sources)
# Optional if duckdb is installed:
pipeline.run_silver(assets)
pipeline.run_gold(sources)
```

# local_lakehouse

Local lakehouse scaffolding with YAML-driven, source-agnostic raw/bronze ingestion.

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
- **dbt**: silver/gold modeling outside this Python ingestion package

## Source configuration (YAML)

Add new sources in `/home/runner/work/local_lakehouse/local_lakehouse/configs/sources.yaml`.

```yaml
sources:
  - name: noaa_weather
    url: https://example.com/weather.csv
    format: csv
    bronze_path: weather/noaa
```

## Usage

```bash
python -m unittest discover -s tests -q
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
# Re-runs append only new rows to bronze files for line-delimited formats.
```

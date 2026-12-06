from pathlib import Path

import pytest

from lakehouse.config import (
    Classification,
    ConfigError,
    load_source,
    load_sources,
    load_table,
    load_tables,
)

SOURCE_YAML = """\
name: open_meteo
type: api
bronze_table: bronze.open_meteo_daily
base_url: https://archive-api.open-meteo.com/v1/archive
watermark:
  field: date
  kind: date
"""

TABLE_YAML = """\
name: weather_daily
source_table: bronze.open_meteo_daily
keys: [date, location]
write_mode: merge-on-read
columns:
  - {name: date, source: time, type: date, nullable: false, classification: public}
  - {name: location, type: string, classification: public}
checks:
  - {rule: not_null, columns: [date], severity: error}
"""


def write(tmp_path: Path, name: str, text: str) -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_load_source_applies_defaults(tmp_path: Path) -> None:
    source = load_source(write(tmp_path, "open_meteo.yaml", SOURCE_YAML))
    assert source.name == "open_meteo"
    assert source.schedule == "@daily"
    assert source.max_retries == 5
    assert source.watermark is not None
    assert source.watermark.kind == "date"


def test_load_table_parses_columns_and_classification(tmp_path: Path) -> None:
    table = load_table(write(tmp_path, "weather_daily.yaml", TABLE_YAML))
    assert table.qualified_name == "silver.weather_daily"
    assert table.write_mode == "merge-on-read"
    assert table.columns[0].classification is Classification.PUBLIC
    assert table.columns[1].nullable is True
    assert table.checks[0].severity.value == "error"


def test_validation_error_names_file_and_field(tmp_path: Path) -> None:
    bad = TABLE_YAML.replace("classification: public", "classificaton: public", 1)
    path = write(tmp_path, "weather_daily.yaml", bad)
    with pytest.raises(ConfigError) as excinfo:
        load_table(path)
    message = str(excinfo.value)
    assert str(path) in message
    assert "columns.0.classificaton" in message


def test_invalid_enum_value_is_reported(tmp_path: Path) -> None:
    bad = TABLE_YAML.replace(
        "classification: public}\n  - {name: location",
        "classification: secret}\n  - {name: location",
    )
    with pytest.raises(ConfigError, match=r"columns\.0\.classification"):
        load_table(write(tmp_path, "t.yaml", bad))


def test_unknown_top_level_key_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="bogus"):
        load_source(write(tmp_path, "s.yaml", SOURCE_YAML + "bogus: 1\n"))


def test_bronze_table_must_be_in_bronze_namespace(tmp_path: Path) -> None:
    bad = SOURCE_YAML.replace("bronze.open_meteo_daily", "silver.open_meteo_daily")
    with pytest.raises(ConfigError, match="bronze_table"):
        load_source(write(tmp_path, "s.yaml", bad))


def test_missing_file_names_the_path(tmp_path: Path) -> None:
    missing = tmp_path / "nope.yaml"
    with pytest.raises(ConfigError, match="nope.yaml"):
        load_source(missing)


def test_malformed_yaml_is_reported(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_source(write(tmp_path, "s.yaml", "name: [unclosed\n"))


def test_non_mapping_yaml_is_reported(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="mapping"):
        load_source(write(tmp_path, "s.yaml", "- a\n- b\n"))


def test_load_directories_sorted_and_empty_ok(tmp_path: Path) -> None:
    write(tmp_path, "b.yaml", SOURCE_YAML.replace("open_meteo", "b_src"))
    write(tmp_path, "a.yaml", SOURCE_YAML.replace("open_meteo", "a_src"))
    assert [s.name for s in load_sources(tmp_path)] == ["a_src", "b_src"]
    assert load_tables(tmp_path / "does_not_exist") == []

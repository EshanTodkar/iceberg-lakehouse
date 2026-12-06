from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from lakehouse.spark import session
from lakehouse.spark.session import SparkConfigError, build_spark_conf, get_spark, iceberg_jar_path


@pytest.fixture
def jars_dir(tmp_path: Path) -> Path:
    (tmp_path / session.ICEBERG_ARTIFACT).write_bytes(b"jar")
    return tmp_path


def test_local_conf_uses_hadoop_catalog(jars_dir: Path, tmp_path: Path) -> None:
    conf = build_spark_conf("local", warehouse=str(tmp_path / "wh"), jars_dir=jars_dir)
    assert conf["spark.sql.catalog.lakehouse.type"] == "hadoop"
    assert conf["spark.sql.catalog.lakehouse.warehouse"] == str(tmp_path / "wh")
    assert conf["spark.sql.defaultCatalog"] == "lakehouse"
    assert conf["spark.driver.extraClassPath"].endswith(session.ICEBERG_ARTIFACT)


def test_local_warehouse_falls_back_to_env(jars_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "/data/wh")
    conf = build_spark_conf("local", jars_dir=jars_dir)
    assert conf["spark.sql.catalog.lakehouse.warehouse"] == "/data/wh"


def test_aws_conf_uses_glue_catalog() -> None:
    conf = build_spark_conf("aws", warehouse="s3://bucket/wh")
    assert conf["spark.sql.catalog.lakehouse.catalog-impl"].endswith("GlueCatalog")
    assert conf["spark.sql.catalog.lakehouse.warehouse"] == "s3://bucket/wh"
    assert "spark.driver.extraClassPath" not in conf


def test_aws_requires_warehouse(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LAKEHOUSE_WAREHOUSE", raising=False)
    with pytest.raises(SparkConfigError, match="LAKEHOUSE_WAREHOUSE"):
        build_spark_conf("aws")


def test_unknown_env_is_rejected() -> None:
    with pytest.raises(SparkConfigError, match="Unknown LAKEHOUSE_ENV"):
        build_spark_conf("staging")


def test_missing_jar_error_points_to_make_setup(tmp_path: Path) -> None:
    with pytest.raises(SparkConfigError, match="make setup"):
        iceberg_jar_path(tmp_path)


def test_get_spark_builds_session_from_conf(
    jars_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("LAKEHOUSE_ENV", raising=False)
    with patch.object(session, "SparkSession") as spark_cls:
        builder = MagicMock()
        builder.appName.return_value = builder
        builder.master.return_value = builder
        builder.config.return_value = builder
        spark_cls.builder = builder
        result = get_spark(warehouse="wh", jars_dir=jars_dir)
    builder.master.assert_called_once_with("local[2]")
    assert result is builder.getOrCreate.return_value
    assert builder.config.call_count == len(build_spark_conf("local", "wh", jars_dir))


def test_get_spark_aws_does_not_force_local_master() -> None:
    with patch.object(session, "SparkSession") as spark_cls:
        builder = MagicMock()
        builder.appName.return_value = builder
        builder.config.return_value = builder
        spark_cls.builder = builder
        get_spark(env="aws", warehouse="s3://b/w")
    builder.master.assert_not_called()

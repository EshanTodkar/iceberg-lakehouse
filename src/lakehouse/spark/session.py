"""Spark session factory: local Hadoop catalog by default, AWS Glue catalog when asked."""

import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

CATALOG = "lakehouse"
ICEBERG_VERSION = "1.12.0"
ICEBERG_ARTIFACT = f"iceberg-spark-runtime-3.5_2.12-{ICEBERG_VERSION}.jar"
REPO_ROOT = Path(__file__).resolve().parents[3]

_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"


class SparkConfigError(RuntimeError):
    """Raised when the environment cannot produce a valid Spark configuration."""


def iceberg_jar_path(jars_dir: Path | None = None) -> Path:
    """Return the pinned Iceberg runtime jar, or raise with the fix if it is missing."""
    base = jars_dir or Path(os.environ.get("LAKEHOUSE_JARS_DIR", REPO_ROOT / ".jars"))
    jar = base / ICEBERG_ARTIFACT
    if not jar.is_file():
        raise SparkConfigError(f"Iceberg runtime jar not found at {jar}. Run `make setup`.")
    return jar


def build_spark_conf(
    env: str,
    warehouse: str | None = None,
    jars_dir: Path | None = None,
) -> dict[str, str]:
    """Return the Spark config for `local` (Hadoop catalog) or `aws` (Glue catalog)."""
    conf = {
        "spark.sql.extensions": _EXTENSIONS,
        "spark.sql.defaultCatalog": CATALOG,
        f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.shuffle.partitions": "4",
        "spark.ui.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
    }
    if env == "local":
        location = (
            warehouse or os.environ.get("LAKEHOUSE_WAREHOUSE") or str(REPO_ROOT / "warehouse")
        )
        conf[f"spark.sql.catalog.{CATALOG}.type"] = "hadoop"
        conf[f"spark.sql.catalog.{CATALOG}.warehouse"] = location
        conf["spark.driver.extraClassPath"] = str(iceberg_jar_path(jars_dir))
    elif env == "aws":
        s3_location = warehouse or os.environ.get("LAKEHOUSE_WAREHOUSE")
        if not s3_location:
            raise SparkConfigError(
                "LAKEHOUSE_WAREHOUSE (an s3:// path) is required when LAKEHOUSE_ENV=aws"
            )
        conf[f"spark.sql.catalog.{CATALOG}.catalog-impl"] = (
            "org.apache.iceberg.aws.glue.GlueCatalog"
        )
        conf[f"spark.sql.catalog.{CATALOG}.io-impl"] = "org.apache.iceberg.aws.s3.S3FileIO"
        conf[f"spark.sql.catalog.{CATALOG}.warehouse"] = s3_location
    else:
        raise SparkConfigError(f"Unknown LAKEHOUSE_ENV '{env}'; expected 'local' or 'aws'")
    return conf


def get_spark(
    env: str | None = None,
    warehouse: str | None = None,
    jars_dir: Path | None = None,
) -> SparkSession:
    """Return a Spark session wired to the Iceberg catalog for the given environment."""
    resolved = env or os.environ.get("LAKEHOUSE_ENV", "local")
    conf = build_spark_conf(resolved, warehouse, jars_dir)
    builder = SparkSession.builder.appName("iceberg-lakehouse")
    if resolved == "local":
        builder = builder.master("local[2]")
    for key, value in conf.items():
        builder = builder.config(key, value)
    logger.info("starting spark session", extra={"env": resolved})
    return builder.getOrCreate()

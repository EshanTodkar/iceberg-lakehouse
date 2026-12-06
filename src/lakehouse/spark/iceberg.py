"""Iceberg helpers: namespaces, table creation and idempotent MERGE."""

import logging
import re
from collections.abc import Mapping, Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)

_NAMESPACE = re.compile(r"^[a-z][a-z0-9_]*$")
_TABLE = re.compile(r"^[a-z][a-z0-9_]*\.[a-z_][a-z0-9_]*$")
_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check(pattern: re.Pattern[str], value: str, what: str) -> str:
    if not pattern.match(value):
        raise ValueError(f"Invalid {what}: {value!r}")
    return value


def ensure_namespace(spark: SparkSession, namespace: str) -> None:
    """Create the Iceberg namespace if it does not exist."""
    _check(_NAMESPACE, namespace, "namespace")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")


def create_table_if_not_exists(
    spark: SparkSession,
    table: str,
    schema: StructType,
    partition_by: Sequence[Column] = (),
    properties: Mapping[str, str] | None = None,
) -> None:
    """Create an Iceberg table from a schema; do nothing if it already exists."""
    _check(_TABLE, table, "table name")
    ensure_namespace(spark, table.split(".")[0])
    if spark.catalog.tableExists(table):
        logger.info("table already exists", extra={"table": table})
        return
    writer = spark.createDataFrame([], schema).writeTo(table).using("iceberg")
    if partition_by:
        first, *rest = partition_by
        writer = writer.partitionedBy(first, *rest)
    for key, value in (properties or {}).items():
        writer = writer.tableProperty(key, value)
    writer.create()


def build_merge_sql(table: str, keys: Sequence[str], source_view: str) -> str:
    """Return a MERGE INTO statement that upserts `source_view` into `table` on `keys`."""
    _check(_TABLE, table, "table name")
    if not keys:
        raise ValueError("merge_into requires at least one key column")
    for key in keys:
        _check(_COLUMN, key, "key column")
    condition = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    return (
        f"MERGE INTO {table} t USING {source_view} s ON {condition} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def merge_into(df: DataFrame, table: str, keys: Sequence[str]) -> None:
    """Upsert `df` into an Iceberg table on `keys`; re-running the same batch is a no-op."""
    view = f"_merge_src_{abs(hash(table)) % 10**8}"
    sql = build_merge_sql(table, keys, view)
    df.createOrReplaceTempView(view)
    try:
        df.sparkSession.sql(sql)
    finally:
        df.sparkSession.catalog.dropTempView(view)

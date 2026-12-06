from unittest.mock import MagicMock

import pytest
from pyspark.sql.types import LongType, StringType, StructField, StructType

from lakehouse.spark.iceberg import (
    build_merge_sql,
    create_table_if_not_exists,
    ensure_namespace,
    merge_into,
)

SCHEMA = StructType([StructField("id", LongType()), StructField("name", StringType())])


def test_build_merge_sql_joins_on_all_keys() -> None:
    sql = build_merge_sql("silver.zones", ["a", "b"], "src")
    assert "MERGE INTO silver.zones t USING src s" in sql
    assert "t.`a` = s.`a` AND t.`b` = s.`b`" in sql
    assert sql.endswith("WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def test_build_merge_sql_requires_keys() -> None:
    with pytest.raises(ValueError, match="at least one key"):
        build_merge_sql("silver.zones", [], "src")


@pytest.mark.parametrize("table", ["zones", "Silver.zones", "silver.zones; DROP TABLE x", "a.b.c"])
def test_invalid_table_names_are_rejected(table: str) -> None:
    with pytest.raises(ValueError, match="Invalid table name"):
        build_merge_sql(table, ["id"], "src")


def test_invalid_key_column_is_rejected() -> None:
    with pytest.raises(ValueError, match="Invalid key column"):
        build_merge_sql("silver.zones", ["id; --"], "src")


def test_ensure_namespace_issues_create_statement() -> None:
    spark = MagicMock()
    ensure_namespace(spark, "silver")
    spark.sql.assert_called_once_with("CREATE NAMESPACE IF NOT EXISTS silver")


def test_ensure_namespace_rejects_bad_names() -> None:
    with pytest.raises(ValueError, match="Invalid namespace"):
        ensure_namespace(MagicMock(), "silver; DROP")


def test_create_table_skips_when_table_exists() -> None:
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    create_table_if_not_exists(spark, "silver.zones", SCHEMA)
    spark.createDataFrame.assert_not_called()


def test_create_table_creates_with_partitions_and_properties() -> None:
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    writer = spark.createDataFrame.return_value.writeTo.return_value.using.return_value
    writer.partitionedBy.return_value = writer
    writer.tableProperty.return_value = writer
    part = MagicMock()
    create_table_if_not_exists(
        spark,
        "silver.zones",
        SCHEMA,
        partition_by=[part],
        properties={"write.merge.mode": "merge-on-read"},
    )
    writer.partitionedBy.assert_called_once_with(part)
    writer.tableProperty.assert_called_once_with("write.merge.mode", "merge-on-read")
    writer.create.assert_called_once_with()


def test_merge_into_registers_view_runs_sql_and_cleans_up() -> None:
    df = MagicMock()
    merge_into(df, "silver.zones", ["id"])
    df.createOrReplaceTempView.assert_called_once()
    sql = df.sparkSession.sql.call_args.args[0]
    assert sql.startswith("MERGE INTO silver.zones")
    df.sparkSession.catalog.dropTempView.assert_called_once()


def test_merge_into_drops_view_even_when_merge_fails() -> None:
    df = MagicMock()
    df.sparkSession.sql.side_effect = RuntimeError("boom")
    with pytest.raises(RuntimeError):
        merge_into(df, "silver.zones", ["id"])
    df.sparkSession.catalog.dropTempView.assert_called_once()

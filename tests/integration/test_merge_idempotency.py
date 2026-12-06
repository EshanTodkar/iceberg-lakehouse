from pyspark.sql import Row, SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from lakehouse.spark.iceberg import create_table_if_not_exists, merge_into

SCHEMA = StructType([StructField("id", LongType(), False), StructField("name", StringType())])
TABLE = "silver.merge_demo"


def test_merging_the_same_batch_twice_leaves_row_count_unchanged(spark: SparkSession) -> None:
    create_table_if_not_exists(spark, TABLE, SCHEMA)
    batch = spark.createDataFrame([Row(id=1, name="a"), Row(id=2, name="b")], SCHEMA)

    merge_into(batch, TABLE, ["id"])
    first = spark.table(TABLE).count()
    merge_into(batch, TABLE, ["id"])

    assert first == 2
    assert spark.table(TABLE).count() == 2


def test_merge_updates_existing_keys_and_inserts_new_ones(spark: SparkSession) -> None:
    table = "silver.merge_upsert"
    create_table_if_not_exists(spark, table, SCHEMA)
    merge_into(spark.createDataFrame([Row(id=1, name="old")], SCHEMA), table, ["id"])
    merge_into(
        spark.createDataFrame([Row(id=1, name="new"), Row(id=3, name="c")], SCHEMA), table, ["id"]
    )

    rows = {r.id: r.name for r in spark.table(table).collect()}
    assert rows == {1: "new", 3: "c"}


def test_create_table_if_not_exists_is_idempotent(spark: SparkSession) -> None:
    table = "silver.create_twice"
    create_table_if_not_exists(spark, table, SCHEMA)
    create_table_if_not_exists(spark, table, SCHEMA)
    assert spark.catalog.tableExists(table)

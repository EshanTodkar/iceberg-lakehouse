from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.spark.session import SparkConfigError, get_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """A local Spark session over a throwaway Iceberg Hadoop catalog."""
    warehouse = Path(tmp_path_factory.mktemp("warehouse"))
    try:
        session = get_spark(env="local", warehouse=warehouse.as_posix())
    except SparkConfigError as exc:
        pytest.fail(str(exc))
    yield session
    session.stop()

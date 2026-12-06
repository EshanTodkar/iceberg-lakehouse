"""Download the pinned Iceberg Spark runtime jar into `.jars/` and verify its SHA-1."""

import hashlib
import logging
import sys
import urllib.request
from pathlib import Path

from lakehouse.spark.session import ICEBERG_ARTIFACT, ICEBERG_VERSION, REPO_ROOT

logger = logging.getLogger("download_jars")

BASE_URL = (
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/"
    f"{ICEBERG_VERSION}/{ICEBERG_ARTIFACT}"
)


def _fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as response:  # noqa: S310 - fixed https URL
        data: bytes = response.read()
    return data


def main() -> int:
    """Fetch the jar unless a verified copy is already present."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    target_dir = REPO_ROOT / ".jars"
    target_dir.mkdir(exist_ok=True)
    target = target_dir / ICEBERG_ARTIFACT
    expected = _fetch(BASE_URL + ".sha1").decode().split()[0]
    if target.is_file() and hashlib.sha1(target.read_bytes()).hexdigest() == expected:  # noqa: S324
        logger.info("%s already present and verified", target.name)
        return 0
    logger.info("downloading %s", ICEBERG_ARTIFACT)
    data = _fetch(BASE_URL)
    actual = hashlib.sha1(data).hexdigest()  # noqa: S324 - Maven publishes SHA-1
    if actual != expected:
        logger.error("checksum mismatch: expected %s, got %s", expected, actual)
        return 1
    Path(target).write_bytes(data)
    logger.info("saved %s", target)
    return 0


if __name__ == "__main__":
    sys.exit(main())

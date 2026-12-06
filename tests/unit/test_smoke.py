import logging

import pytest

import lakehouse
from lakehouse.cli import main


def test_package_exposes_version() -> None:
    assert lakehouse.__version__ == "0.1.0"


def test_cli_stub_logs_and_returns(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO):
        main()
    assert "stub" in caplog.text

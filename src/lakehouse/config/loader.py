"""Load and validate source and table YAML, naming the file and field on every error."""

from pathlib import Path
from typing import Any, TypeVar

import yaml
from pydantic import BaseModel, ValidationError

from lakehouse.config.models import SourceConfig, TableConfig

T = TypeVar("T", bound=BaseModel)

PACKAGE_DIR = Path(__file__).resolve().parent.parent


class ConfigError(ValueError):
    """Raised when a config file is unreadable or fails validation."""


def _format_validation_error(path: Path, exc: ValidationError) -> str:
    lines = [f"{path}: invalid config"]
    for err in exc.errors():
        field = ".".join(str(part) for part in err["loc"]) or "<root>"
        lines.append(f"  field '{field}': {err['msg']}")
    return "\n".join(lines)


def _load(path: Path, model: type[T]) -> T:
    try:
        raw: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(f"{path}: cannot read file ({exc.strerror})") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path}: invalid YAML ({exc})") from exc
    if not isinstance(raw, dict):
        raise ConfigError(f"{path}: expected a mapping at the top level")
    try:
        return model.model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(_format_validation_error(path, exc)) from exc


def load_source(path: Path) -> SourceConfig:
    """Load and validate one source YAML file."""
    return _load(path, SourceConfig)


def load_table(path: Path) -> TableConfig:
    """Load and validate one table YAML file."""
    return _load(path, TableConfig)


def load_sources(directory: Path | None = None) -> list[SourceConfig]:
    """Load every `*.yaml` in the sources directory, sorted by file name."""
    base = directory or PACKAGE_DIR / "sources"
    return [load_source(p) for p in sorted(base.glob("*.yaml"))]


def load_tables(directory: Path | None = None) -> list[TableConfig]:
    """Load every `*.yaml` in the tables directory, sorted by file name."""
    base = directory or PACKAGE_DIR / "tables"
    return [load_table(p) for p in sorted(base.glob("*.yaml"))]

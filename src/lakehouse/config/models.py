"""Pydantic models for `sources/*.yaml` and `tables/*.yaml`."""

from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Identifier = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$")]


class _Strict(BaseModel):
    """Base model that rejects unknown keys so YAML typos fail loudly."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class Classification(StrEnum):
    """Column sensitivity classes (FR-5.1)."""

    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    PERSONAL = "personal"


class Severity(StrEnum):
    """What a failed check does to the run."""

    WARN = "warn"
    ERROR = "error"


class Watermark(_Strict):
    """High-watermark column used for incremental API loads."""

    field: str
    kind: Literal["timestamp", "date"]


class SourceConfig(_Strict):
    """One ingestion source (`src/lakehouse/sources/<name>.yaml`)."""

    name: Identifier
    type: Literal["file", "api"]
    bronze_table: str = Field(pattern=r"^bronze\.[a-z][a-z0-9_]*$")
    base_url: str | None = None
    path_template: str | None = None
    schedule: str = "@daily"
    watermark: Watermark | None = None
    max_retries: int = Field(default=5, ge=0)
    schema_hints: dict[str, str] = Field(default_factory=dict)


class ColumnConfig(_Strict):
    """One Silver column: where it comes from, its type and its classification."""

    name: Identifier
    source: str | None = None
    type: str
    nullable: bool = True
    classification: Classification | None = None


class CheckConfig(_Strict):
    """A declarative data-quality check (evaluated from M6)."""

    rule: Literal["not_null", "unique", "range", "accepted_values", "relationship"]
    columns: list[str] = Field(min_length=1)
    severity: Severity = Severity.ERROR
    min: float | None = None
    max: float | None = None
    values: list[str] | None = None
    to_table: str | None = None


class TableConfig(_Strict):
    """One Silver table (`src/lakehouse/tables/<name>.yaml`)."""

    name: Identifier
    source_table: str = Field(pattern=r"^bronze\.[a-z][a-z0-9_]*$")
    keys: list[str] = Field(min_length=1)
    columns: list[ColumnConfig] = Field(min_length=1)
    write_mode: Literal["copy-on-write", "merge-on-read"] = "copy-on-write"
    partition_by: list[str] = Field(default_factory=list)
    checks: list[CheckConfig] = Field(default_factory=list)

    @property
    def qualified_name(self) -> str:
        """Return the Iceberg identifier, e.g. `silver.taxi_trips`."""
        return f"silver.{self.name}"

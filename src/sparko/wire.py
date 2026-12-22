"""Local JSON interchange. The caller supplies the expected record type."""

import json
from dataclasses import fields
from enum import StrEnum
from typing import TypeVar, get_args, get_origin

from .domain import (
    SCHEMA_VERSION,
    Candidate,
    Capabilities,
    Decision,
    ExecutionOutcome,
    Fingerprint,
    MetricWindow,
    Reason,
    Record,
    Report,
    Reservation,
)

# Extra dataclass fields have no v1 privacy classification.
_RECORDS = (
    Capabilities,
    Fingerprint,
    MetricWindow,
    Candidate,
    Decision,
    Reservation,
    ExecutionOutcome,
    Report,
)

T = TypeVar("T", bound=Record)


class SchemaError(ValueError):
    """Invalid input. Messages never include the payload."""

    reason = Reason.INVALID_SCHEMA


class UnsupportedSchema(SchemaError):
    """Skip this record without interpreting it as an older version."""

    reason = Reason.UNSUPPORTED_SCHEMA


def _public(record: object) -> dict[str, object]:
    if not isinstance(record, Record) or type(record) not in _RECORDS:
        raise TypeError("expected record")
    return {
        f.name: getattr(record, f.name)
        for f in fields(record)
        if not f.metadata.get("local")
    }


def dumps(record: Record) -> str:
    return json.dumps(
        _public(record),
        default=_public,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise SchemaError("duplicate field")
    return result


def _read(data: object, cls: type[T]) -> T:
    if cls not in _RECORDS:
        raise SchemaError("unknown record type")
    if not isinstance(data, dict) or type(data.get("schema_version")) is not int:
        raise SchemaError("missing or invalid schema version")
    if data["schema_version"] != SCHEMA_VERSION:
        raise UnsupportedSchema("unsupported schema version")

    # Only types declared by the local dataclasses can be constructed.
    values = data.copy()
    for field in fields(cls):
        if field.metadata.get("local"):
            if field.name in values:
                raise SchemaError("local field")
            continue
        value = values.get(field.name)
        if value is None:
            continue
        if get_origin(field.type) is tuple:
            if not isinstance(value, list):
                raise SchemaError("expected array")
            member, _ = get_args(field.type)
            values[field.name] = tuple(member(item) for item in value)
            continue
        kind = (get_args(field.type) or (field.type,))[0]
        if issubclass(kind, Record):
            values[field.name] = _read(value, kind)
        elif issubclass(kind, StrEnum):
            values[field.name] = kind(value)
    # Required fields, unexpected keys and semantic constraints are checked here.
    return cls(**values)


def loads(payload: str, cls: type[T]) -> T:
    """Decode one event or report. A rejected record never becomes partial evidence."""
    try:
        return _read(json.loads(payload, object_pairs_hook=_unique), cls)
    except SchemaError:
        raise
    except (TypeError, ValueError, RecursionError):
        raise SchemaError("invalid record") from None

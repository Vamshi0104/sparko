"""Frozen public surface. Do not regenerate fixtures as part of the check."""

import inspect
import json
from dataclasses import MISSING, fields
from enum import StrEnum
from pathlib import Path
from types import UnionType
from typing import Any, get_args, get_origin

import pytest

import sparko
from sparko import wire

FIXTURES = Path(__file__).parent / "fixtures"


def public() -> dict[str, str]:
    result = {}
    for name in sparko.__all__:
        cls = getattr(sparko, name)
        result[name] = str(inspect.signature(cls))
        for key, value in vars(cls).items():
            if key.startswith("_") and key not in ("__enter__", "__exit__"):
                continue
            if isinstance(value, property):
                assert value.fget is not None
                result[name + "." + key] = "property " + str(
                    inspect.signature(value.fget)
                )
            elif callable(getattr(cls, key)):
                result[name + "." + key] = (
                    type(value).__name__
                    + " "
                    + str(inspect.signature(getattr(cls, key)))
                )
    return result


def shape(t: Any) -> dict[str, Any]:
    if get_origin(t) is UnionType:
        return {"anyOf": [shape(x) for x in get_args(t)]}
    if get_origin(t) is tuple:
        return {"type": "array", "items": shape(get_args(t)[0])}
    if t in wire._RECORDS:
        return {"$ref": "#/$defs/" + t.__name__}
    if issubclass(t, StrEnum):
        return {"type": "string", "enum": [x.value for x in t]}
    return {
        "type": {int: "integer", str: "string", bool: "boolean", type(None): "null"}[t]
    }


def schema() -> dict[str, Any]:
    records = {}
    for cls in wire._RECORDS:
        props = {}
        required = []
        for field in fields(cls):
            if field.metadata.get("local"):
                continue
            spec = shape(field.type)
            if field.name == "schema_version":
                spec["const"] = field.default
            if field.default is MISSING or field.name == "schema_version":
                required.append(field.name)
            else:
                spec["default"] = field.default
            props[field.name] = spec
        records[cls.__name__] = {
            "type": "object",
            "properties": props,
            "required": required,
            "additionalProperties": False,
        }
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$defs": records,
        "anyOf": [shape(t) for t in wire._RECORDS],
    }


def check(name: str, actual: dict[str, Any]) -> None:
    assert json.loads((FIXTURES / name).read_text()) == actual


def test_baselines() -> None:
    check("public.json", public())
    check("wire-v1.json", schema())


def test_breaking_changes_detected() -> None:
    symbols = public()
    symbols["Sparko.enable"] = symbols["Sparko.enable"].replace("'observe'", "'apply'")
    with pytest.raises(AssertionError):
        check("public.json", symbols)
    changed = schema()
    changed["$defs"]["MetricWindow"]["properties"].pop("gc_ms")
    with pytest.raises(AssertionError):
        check("wire-v1.json", changed)

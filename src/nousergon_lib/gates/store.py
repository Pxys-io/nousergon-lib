"""Decoded JSON, narrowed once: every reader of an outside answer goes through :func:`as_json_object`."""

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

__all__ = [
    "JsonObject",
    "as_json_object",
]


#: A decoded JSON object: a value proven to carry keys, so a field read narrows
#: once instead of guessing at an attribute. Values stay ``object`` because a
#: document's shape is decided by what was written. Every reader of an outside
#: answer narrows through :func:`as_json_object`, so "this is an object" has one
#: definition.
JsonObject = Mapping[object, object]


def as_json_object(value: object) -> JsonObject | None:
    """``value`` as a JSON object, or ``None`` when it is another JSON shape.

    The ``cast`` only names the key and value types of the ``Mapping`` the
    ``isinstance`` test established.
    """
    if not isinstance(value, Mapping):
        return None
    return cast(JsonObject, value)

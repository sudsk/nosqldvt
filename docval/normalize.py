"""Canonical, order-independent representation and hashing of BSON documents.

Two documents hash equal when they hold the same data, regardless of:
  * field order inside sub-documents (MongoDB preserves insertion order; a
    migration pipeline may not);
  * numeric BSON type, when numeric_mode == "value" (int32 1, int64 1,
    double 1.0 and Decimal128 "1" are all the number 1).

Array order is significant, as it is in MongoDB.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
import re
import uuid
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Iterable, List, Mapping, Tuple

from bson import Binary, Code, DBRef, Decimal128, Int64, MaxKey, MinKey, ObjectId, Regex, Timestamp

try:  # pymongo >= 4.3
    from bson.datetime_ms import DatetimeMS  # type: ignore
except Exception:  # pragma: no cover
    DatetimeMS = None  # type: ignore


def _num(value: Decimal) -> str:
    """Normalised decimal string: 1, 1.0, 1E+0 -> '1'; 1.50 -> '1.5'."""
    if value.is_nan():
        return "nan"
    if value.is_infinite():
        return "inf" if value > 0 else "-inf"
    if value == 0:
        return "0"
    norm = value.normalize()
    # Avoid exponent form for integers like 1E+3
    if norm == norm.to_integral_value():
        return str(norm.quantize(Decimal(1)))
    return format(norm, "f")


def canonical(value: Any, numeric_mode: str = "value") -> Any:
    """Return a JSON-serialisable, type-tagged canonical form of a BSON value."""
    strict = numeric_mode == "strict"

    if value is None:
        return ["null"]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, Int64):
        return ["long", str(int(value))] if strict else ["num", str(int(value))]
    if isinstance(value, int):
        if strict:
            return ["int" if -(2**31) <= value < 2**31 else "long", str(value)]
        return ["num", str(value)]
    if isinstance(value, float):
        if strict:
            return ["double", repr(value)]
        if math.isnan(value):
            return ["num", "nan"]
        if math.isinf(value):
            return ["num", "inf" if value > 0 else "-inf"]
        return ["num", _num(Decimal(repr(value)))]
    if isinstance(value, Decimal128):
        dec = value.to_decimal()
        if strict:
            return ["decimal", str(dec)]
        return ["num", _num(dec)]
    if isinstance(value, Decimal):
        return ["num", _num(value)]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, ObjectId):
        return ["oid", str(value)]
    if isinstance(value, _dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(_dt.timezone.utc).replace(tzinfo=None)
        # BSON dates are millisecond precision.
        millis =(value - _dt.datetime(1970, 1, 1)) // _dt.timedelta(milliseconds=1)
        return ["date", millis]
    if DatetimeMS is not None and isinstance(value, DatetimeMS):
        return ["date", int(value)]
    if isinstance(value, uuid.UUID):
        return ["uuid", str(value)]
    if isinstance(value, Binary):
        if value.subtype in (3, 4):
            try:
                return ["uuid", str(value.as_uuid(value.subtype))]
            except Exception:
                pass
        return ["bin", int(value.subtype), bytes(value).hex()]
    if isinstance(value, (bytes, bytearray)):
        return ["bin", 0, bytes(value).hex()]
    if isinstance(value, DBRef):
        return ["dbref", value.collection, canonical(value.id, numeric_mode), value.database]
    if isinstance(value, Code):
        return ["code", str(value), canonical(dict(value.scope), numeric_mode) if value.scope else None]
    if isinstance(value, Regex):
        return ["regex", value.pattern, _regex_flags(value.flags)]
    if isinstance(value, re.Pattern):
        return ["regex", value.pattern, _regex_flags(Regex.from_native(value).flags)]
    if isinstance(value, Timestamp):
        return ["ts", value.time, value.inc]
    if isinstance(value, MinKey):
        return ["minkey"]
    if isinstance(value, MaxKey):
        return ["maxkey"]
    if isinstance(value, Mapping):
        return ["obj", [[str(k), canonical(v, numeric_mode)] for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))]]
    if isinstance(value, (list, tuple)):
        return ["arr", [canonical(v, numeric_mode) for v in value]]
    # Unknown type: fall back to its repr so differences are still detected.
    return ["other", type(value).__name__, repr(value)]


def _regex_flags(flags: Any) -> str:
    if isinstance(flags, str):
        return "".join(sorted(flags))
    letters = {2: "i", 4: "l", 8: "m", 16: "s", 32: "u", 64: "x"}
    return "".join(sorted(ch for bit, ch in letters.items() if flags & bit))


def canonical_bytes(value: Any, numeric_mode: str = "value") -> bytes:
    return json.dumps(canonical(value, numeric_mode), separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def doc_hash(doc: Mapping[str, Any], numeric_mode: str = "value") -> str:
    return hashlib.blake2b(canonical_bytes(doc, numeric_mode), digest_size=16).hexdigest()


def id_key(value: Any) -> str:
    """Stable string key for an _id value, usable as a dict key across source/target.

    Uses strict numeric typing off: Firestore may store the same _id with a
    different numeric width, which is still the same document.
    """
    return canonical_bytes(value, "value").decode("utf-8")


def display(value: Any, limit: int = 300) -> str:
    """Human-readable, truncated Extended JSON for reports."""
    from bson import json_util

    try:
        text = json_util.dumps(value, json_options=json_util.RELAXED_JSON_OPTIONS)
    except Exception:
        text = repr(value)
    return text if len(text) <= limit else text[: limit - 3] + "..."


def remove_fields(doc: Dict[str, Any], paths: Iterable[str]) -> Dict[str, Any]:
    """Return a copy of doc with the given dotted paths removed.

    A path that crosses an array removes the field from every element.
    """
    paths = [p for p in paths if p]
    if not paths:
        return doc
    out = _copy(doc)
    for path in paths:
        _remove(out, path.split("."))
    return out


def _copy(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {k: _copy(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_copy(v) for v in value]
    return value


def _remove(node: Any, parts: List[str]) -> None:
    if isinstance(node, list):
        for item in node:
            _remove(item, parts)
        return
    if not isinstance(node, dict) or not parts:
        return
    head, rest = parts[0], parts[1:]
    if head not in node:
        return
    if rest:
        _remove(node[head], rest)
    else:
        del node[head]


_MISSING = object()


def field_diffs(src: Any, tgt: Any, numeric_mode: str = "value", path: str = "", limit: int = 10) -> List[Tuple[str, Any, Any]]:
    """List (path, source_value, target_value) for the first `limit` differing paths."""
    out: List[Tuple[str, Any, Any]] = []
    _diff(src, tgt, numeric_mode, path, out, limit)
    return out


def _diff(a: Any, b: Any, mode: str, path: str, out: list, limit: int) -> None:
    if len(out) >= limit:
        return
    if isinstance(a, Mapping) and isinstance(b, Mapping):
        for key in sorted(set(a) | set(b), key=str):
            sub = f"{path}.{key}" if path else str(key)
            av, bv = a.get(key, _MISSING), b.get(key, _MISSING)
            if av is _MISSING or bv is _MISSING:
                out.append((sub, "<missing>" if av is _MISSING else av, "<missing>" if bv is _MISSING else bv))
            else:
                _diff(av, bv, mode, sub, out, limit)
            if len(out) >= limit:
                return
        return
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        for i, (av, bv) in enumerate(zip(a, b)):
            _diff(av, bv, mode, f"{path}.{i}" if path else str(i), out, limit)
            if len(out) >= limit:
                return
        return
    if canonical(a, mode) != canonical(b, mode):
        out.append((path or "<root>", a, b))


def numbers_close(a: Any, b: Any, tolerance: float) -> bool:
    """Compare two numeric aggregate results with a relative tolerance."""
    try:
        da = Decimal(str(a.to_decimal() if isinstance(a, Decimal128) else a))
        db = Decimal(str(b.to_decimal() if isinstance(b, Decimal128) else b))
    except (InvalidOperation, TypeError, ValueError):
        return False
    if da == db:
        return True
    if da.is_nan() or db.is_nan():
        return da.is_nan() and db.is_nan()
    scale = max(abs(da), abs(db), Decimal(1))
    return abs(da - db) / scale <= Decimal(str(tolerance))

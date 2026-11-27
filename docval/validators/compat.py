"""Compat level: scan the *source* for data Firestore with MongoDB compatibility will reject.

Run it before migrating (target not required to contain data) to predict
Dead Letter Queue entries. Limits checked (Firestore quotas & limits page):

  * _id must be ObjectId, String, 32/64-bit integer, Double or Binary
    (or an object whose values are those types / arrays of them)
  * _id no larger than 1,500 bytes
  * document no larger than 16 MiB
  * field names: not empty, not matching __.*__, no larger than 1,500 bytes
  * map/array nesting depth no more than 20
  * unsupported BSON types (DBRef / DBPointer by default)

Note: pymongo decodes BSON `undefined` to None and `symbol` to str, so those
two deprecated types cannot be detected client-side.
"""

from __future__ import annotations

import math
import re
import uuid
from typing import Any, Dict, List, Mapping

import bson
from bson import Binary, DBRef, Code, Int64, ObjectId

from ..normalize import display
from ..results import ERROR, FAIL, PASS, Result
from . import Context

MAX_ID_BYTES = 1500
MAX_DOC_BYTES = 16 * 1024 * 1024
MAX_FIELD_NAME_BYTES = 1500
MAX_DEPTH = 20
_RESERVED = re.compile(r"^__.*__$")

CHECKS = (
    "id_type",
    "id_size",
    "doc_size",
    "field_name_empty",
    "field_name_reserved",
    "field_name_size",
    "nesting_depth",
    "unsupported_type",
)

_UNSUPPORTED = {"DBRef": DBRef, "Code": Code}


def run(ctx: Context) -> List[Result]:
    name = ctx.spec.name
    cfg = ctx.settings.get("compat", {}) or {}
    max_details = int(cfg.get("max_violation_details", 100))
    unsupported = tuple(_UNSUPPORTED[t] for t in cfg.get("unsupported_types", ["DBRef"]) if t in _UNSUPPORTED)

    counts: Dict[str, int] = {c: 0 for c in CHECKS}
    examples: Dict[str, List[Dict[str, str]]] = {c: [] for c in CHECKS}
    scanned = 0
    try:
        for doc in _iterate(ctx, cfg):
            scanned += 1
            for check, where in _violations(doc, unsupported):
                counts[check] += 1
                if len(examples[check]) < max_details:
                    examples[check].append({"_id": display(doc.get("_id")), "where": where})
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "compat", "scan", ERROR, detail={"error": str(exc), "scanned_before_error": scanned})]

    results = [Result(name, "compat", "scanned", PASS, source_value=str(scanned))]
    for check in CHECKS:
        n = counts[check]
        results.append(Result(name, "compat", check, FAIL if n else PASS, source_value=str(n),
                              detail={"examples": examples[check]} if n else None))
    return results


def _iterate(ctx: Context, cfg: Dict[str, Any]):
    rate = cfg.get("sample_rate")
    if rate:
        count = ctx.source.count_documents(ctx.filter)
        size = max(1, math.ceil(count * float(rate))) if count else 0
        if not size:
            return iter(())
        pipeline: List[Dict[str, Any]] = ([{"$match": ctx.filter}] if ctx.filter else []) + [{"$sample": {"size": size}}]
        return ctx.source.aggregate(pipeline, allowDiskUse=True)
    return ctx.source.find(ctx.filter)


def _id_ok(value: Any, top: bool = True) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, (ObjectId, str, int, Int64, float, Binary, bytes, uuid.UUID)):
        return True
    if isinstance(value, Mapping) and top:
        return all(_id_ok(v, top=False) or (isinstance(v, list) and all(_id_ok(x, top=False) for x in v)) for v in value.values())
    return False


def _violations(doc: Mapping[str, Any], unsupported: tuple):
    _id = doc.get("_id")
    if not _id_ok(_id):
        yield "id_type", type(_id).__name__
    try:
        id_bytes = len(bson.encode({"_id": _id})) - 10  # minus document/element framing
        if id_bytes > MAX_ID_BYTES:
            yield "id_size", f"{id_bytes} bytes"
        doc_bytes = len(bson.encode(doc))
        if doc_bytes > MAX_DOC_BYTES:
            yield "doc_size", f"{doc_bytes} bytes"
    except Exception as exc:  # noqa: BLE001
        yield "doc_size", f"cannot encode: {exc}"
    yield from _walk(doc, "", 1, unsupported)


def _walk(node: Any, path: str, depth: int, unsupported: tuple):
    if isinstance(node, Mapping):
        if depth > MAX_DEPTH:
            yield "nesting_depth", path
            return
        for key, value in node.items():
            key = str(key)
            sub = f"{path}.{key}" if path else key
            if key == "":
                yield "field_name_empty", path or "<root>"
            elif _RESERVED.match(key):
                yield "field_name_reserved", sub
            elif len(key.encode("utf-8")) > MAX_FIELD_NAME_BYTES:
                yield "field_name_size", sub[:80] + "..."
            if unsupported and isinstance(value, unsupported):
                yield "unsupported_type", f"{sub} ({type(value).__name__})"
            elif isinstance(value, (Mapping, list)):
                yield from _walk(value, sub, depth + 1, unsupported)
    elif isinstance(node, list):
        if depth > MAX_DEPTH:
            yield "nesting_depth", path
            return
        for i, value in enumerate(node):
            sub = f"{path}.{i}"
            if unsupported and isinstance(value, unsupported):
                yield "unsupported_type", f"{sub} ({type(value).__name__})"
            elif isinstance(value, (Mapping, list)):
                yield from _walk(value, sub, depth + 1, unsupported)

"""Aggregate level (DVT "column" validation) for documents.

For each field path, computed server-side on both sides with $group:
  exists  - documents where the path is present
  nulls   - documents where the value is null
  min/max - BSON-ordered min and max
  sum     - sum of numeric values (non-numerics ignored)
plus, optionally, the distribution of BSON types for the path.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Set, Tuple

from ..normalize import canonical, numbers_close
from ..results import ERROR, FAIL, PASS, Result, as_str
from . import Context

_NUMERIC_TYPES = {"int", "long", "double", "decimal"}
_FIELDS_PER_PIPELINE = 40


def run(ctx: Context) -> List[Result]:
    name = ctx.spec.name
    cfg = ctx.settings["aggregate"]
    try:
        fields, containers = _fields(ctx, cfg)
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "aggregate", "discover_fields", ERROR, detail={"error": str(exc)})]
    if not fields:
        return []

    results: List[Result] = []
    for i in range(0, len(fields), _FIELDS_PER_PIPELINE):
        chunk = fields[i : i + _FIELDS_PER_PIPELINE]
        try:
            results.extend(_stats_for(ctx, chunk, containers))
        except _SideError:
            # One unsupported operator/value should not hide every field in the
            # chunk: retry field by field and report errors individually.
            for path in chunk:
                try:
                    results.extend(_stats_for(ctx, [path], containers))
                except _SideError as exc:
                    results.append(Result(name, "aggregate", "field_stats", ERROR, field=path,
                                          detail={"side": exc.side, "error": str(exc.error)}))

    if cfg.get("type_distribution", True):
        for path in fields:
            results.append(_type_distribution(ctx, path))
    return results


class _SideError(Exception):
    def __init__(self, side: str, error: Exception):
        super().__init__(f"{side}: {error}")
        self.side, self.error = side, error


def _stats_for(ctx: Context, fields: List[str], containers: Set[str]) -> List[Result]:
    pipeline = _group_pipeline(ctx.filter, fields, containers)
    try:
        src = _first(ctx.source.aggregate(pipeline, allowDiskUse=True))
    except Exception as exc:  # noqa: BLE001
        raise _SideError("source", exc) from exc
    try:
        tgt = _first(ctx.target.aggregate(pipeline))
    except Exception as exc:  # noqa: BLE001
        raise _SideError("target", exc) from exc
    out: List[Result] = []
    for j, path in enumerate(fields):
        out.extend(_compare_stats(ctx, path, f"f{j}", src, tgt, path in containers))
    return out


def _first(cursor) -> Dict[str, Any]:
    for doc in cursor:
        return doc
    return {}


def _fields(ctx: Context, cfg: Dict[str, Any]) -> Tuple[List[str], Set[str]]:
    """Field paths to check, plus the subset seen holding objects/arrays.

    min/max/sum are only computed for scalar fields: for sub-documents and
    arrays they add little over the document-level hash.
    """
    configured = cfg.get("fields", "auto")
    excluded = set(ctx.exclude_fields)
    if configured != "auto":
        return [f for f in configured if not _is_excluded(f, excluded)], set()
    sample_size = int(cfg.get("discover_sample_size", 1000))
    max_depth = int(cfg.get("max_depth", 2))
    pipeline: List[Dict[str, Any]] = []
    if ctx.filter:
        pipeline.append({"$match": ctx.filter})
    pipeline.append({"$sample": {"size": sample_size}})
    paths: Set[str] = set()
    containers: Set[str] = set()
    for doc in ctx.source.aggregate(pipeline, allowDiskUse=True):
        _collect_paths(doc, "", 1, max_depth, paths, containers)
    paths.discard("_id")
    fields = sorted(p for p in paths if not _is_excluded(p, excluded))
    return fields, containers & set(fields)


def _collect_paths(doc: Mapping[str, Any], prefix: str, depth: int, max_depth: int, out: Set[str], containers: Set[str]) -> None:
    for key, value in doc.items():
        key = str(key)
        if not key or "$" in key or "." in key:
            continue  # cannot be referenced in an aggregation expression
        path = f"{prefix}.{key}" if prefix else key
        out.add(path)
        if isinstance(value, (Mapping, list)):
            containers.add(path)
        if isinstance(value, Mapping) and depth < max_depth:
            _collect_paths(value, path, depth + 1, max_depth, out, containers)


def _is_excluded(path: str, excluded: Set[str]) -> bool:
    return any(path == e or path.startswith(e + ".") for e in excluded)


def _group_pipeline(filter_: Dict[str, Any], fields: List[str], containers: Set[str]) -> List[Dict[str, Any]]:
    group: Dict[str, Any] = {"_id": None}
    for j, path in enumerate(fields):
        ref = f"${path}"
        a = f"f{j}"
        group[f"{a}_exists"] = {"$sum": {"$cond": [{"$eq": [{"$type": ref}, "missing"]}, 0, 1]}}
        group[f"{a}_nulls"] = {"$sum": {"$cond": [{"$eq": [{"$type": ref}, "null"]}, 1, 0]}}
        if path in containers:
            continue
        group[f"{a}_min"] = {"$min": ref}
        group[f"{a}_max"] = {"$max": ref}
        group[f"{a}_sum"] = {"$sum": ref}
    pipeline: List[Dict[str, Any]] = []
    if filter_:
        pipeline.append({"$match": filter_})
    pipeline.append({"$group": group})
    return pipeline


def _compare_stats(ctx: Context, path: str, alias: str, src: Dict[str, Any], tgt: Dict[str, Any], container: bool) -> List[Result]:
    name = ctx.spec.name
    tol = float(ctx.settings.get("float_tolerance", 1e-9))
    out: List[Result] = []
    metrics = ("exists", "nulls") if container else ("exists", "nulls", "min", "max", "sum")
    for metric in metrics:
        sv, tv = src.get(f"{alias}_{metric}"), tgt.get(f"{alias}_{metric}")
        if metric in ("exists", "nulls"):
            ok = (sv or 0) == (tv or 0)
        elif metric == "sum":
            ok = numbers_close(sv or 0, tv or 0, tol)
        else:
            ok = canonical(sv, ctx.numeric_mode) == canonical(tv, ctx.numeric_mode)
            if not ok and _both_numeric(sv, tv):
                ok = numbers_close(sv, tv, tol)
        out.append(Result(name, "aggregate", metric, PASS if ok else FAIL, field=path,
                          source_value=as_str(sv), target_value=as_str(tv)))
    return out


def _both_numeric(a: Any, b: Any) -> bool:
    return canonical(a)[0] == "num" and canonical(b)[0] == "num"


def _type_distribution(ctx: Context, path: str) -> Result:
    name = ctx.spec.name
    pipeline: List[Dict[str, Any]] = []
    if ctx.filter:
        pipeline.append({"$match": ctx.filter})
    pipeline.append({"$group": {"_id": {"$type": f"${path}"}, "n": {"$sum": 1}}})
    try:
        src = _types(ctx.source.aggregate(pipeline, allowDiskUse=True), ctx.numeric_mode)
        tgt = _types(ctx.target.aggregate(pipeline), ctx.numeric_mode)
    except Exception as exc:  # noqa: BLE001
        return Result(name, "aggregate", "types", ERROR, field=path, detail={"error": str(exc)})
    return Result(name, "aggregate", "types", PASS if src == tgt else FAIL, field=path,
                  source_value=_fmt_types(src), target_value=_fmt_types(tgt))


def _types(cursor, numeric_mode: str) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for row in cursor:
        t = row["_id"]
        if numeric_mode == "value" and t in _NUMERIC_TYPES:
            t = "number"
        out[t] = out.get(t, 0) + int(row["n"])
    out.pop("missing", None)  # already covered by the exists metric
    return out


def _fmt_types(types: Dict[str, int]) -> str:
    return ", ".join(f"{k}:{v}" for k, v in sorted(types.items()))

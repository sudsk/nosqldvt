"""Aggregate level (DVT "column" validation) for records.

For each field path, computed server-side by each connector:
  exists  - records where the path is present
  nulls   - records where the value is null
  min/max - min and max (scalar fields only)
  sum     - sum of numeric values (scalar fields only)
plus, optionally, the distribution of value types for the path.
"""

from __future__ import annotations

from typing import Any, Dict, List, Set

from ..connectors.base import NotSupported
from ..normalize import canonical, numbers_close
from ..results import ERROR, FAIL, INFO, PASS, Result, as_str
from . import Context

_NUMERIC_TYPES = {"int", "long", "double", "decimal"}
_FIELDS_PER_QUERY = 40


class _SideError(Exception):
    def __init__(self, side: str, error: Exception):
        super().__init__(f"{side}: {error}")
        self.side, self.error = side, error


def run(ctx: Context) -> List[Result]:
    name = ctx.src_coll
    cfg = ctx.settings["aggregate"]
    try:
        fields, containers = _fields(ctx, cfg)
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "aggregate", "discover_fields", ERROR, detail={"error": str(exc)})]
    if not fields:
        return []

    results: List[Result] = []
    for i in range(0, len(fields), _FIELDS_PER_QUERY):
        chunk = fields[i : i + _FIELDS_PER_QUERY]
        try:
            results.extend(_stats_for(ctx, chunk, containers))
        except NotSupported:
            results.append(Result(name, "aggregate", "field_stats", INFO, detail={"skipped": "not supported by connector"}))
            break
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
            res = _type_distribution(ctx, path)
            results.append(res)
            if res.status == INFO:
                break
    return results


def _fields(ctx: Context, cfg: Dict[str, Any]):
    """Field paths to check, plus the subset seen holding objects/arrays."""
    excluded = set(ctx.exclude_fields)
    configured = cfg.get("fields", "auto")
    if configured != "auto":
        return [f for f in configured if not _is_excluded(f, excluded)], set()
    paths, containers = ctx.source.discover_fields(
        ctx.src_coll, ctx.filter, int(cfg.get("discover_sample_size", 1000)), int(cfg.get("max_depth", 2))
    )
    key = ctx.source.key_label
    fields = [p for p in paths if p != key and not _is_excluded(p, excluded)]
    return fields, set(containers) & set(fields)


def _is_excluded(path: str, excluded: Set[str]) -> bool:
    return any(path == e or path.startswith(e + ".") for e in excluded)


def _stats_for(ctx: Context, fields: List[str], containers: Set[str]) -> List[Result]:
    try:
        src = ctx.source.field_stats(ctx.src_coll, ctx.filter, fields, containers)
    except NotSupported:
        raise
    except Exception as exc:  # noqa: BLE001
        raise _SideError("source", exc) from exc
    try:
        tgt = ctx.target.field_stats(ctx.tgt_coll, ctx.filter, fields, containers)
    except NotSupported:
        raise
    except Exception as exc:  # noqa: BLE001
        raise _SideError("target", exc) from exc
    out: List[Result] = []
    for path in fields:
        out.extend(_compare_stats(ctx, path, src.get(path, {}), tgt.get(path, {}), path in containers))
    return out


def _compare_stats(ctx: Context, path: str, src: Dict[str, Any], tgt: Dict[str, Any], container: bool) -> List[Result]:
    name = ctx.src_coll
    tol = float(ctx.settings.get("float_tolerance", 1e-9))
    out: List[Result] = []
    metrics = ("exists", "nulls") if container else ("exists", "nulls", "min", "max", "sum")
    for metric in metrics:
        sv, tv = src.get(metric), tgt.get(metric)
        if metric in ("exists", "nulls"):
            ok = (sv or 0) == (tv or 0)
        elif metric == "sum":
            ok = numbers_close(sv or 0, tv or 0, tol)
        else:
            ok = canonical(sv, ctx.numeric_mode) == canonical(tv, ctx.numeric_mode)
            if not ok and canonical(sv)[0] == "num" and canonical(tv)[0] == "num":
                ok = numbers_close(sv, tv, tol)
        out.append(Result(name, "aggregate", metric, PASS if ok else FAIL, field=path,
                          source_value=as_str(sv), target_value=as_str(tv)))
    return out


def _type_distribution(ctx: Context, path: str) -> Result:
    name = ctx.src_coll
    try:
        src = _normalise_types(ctx.source.type_distribution(ctx.src_coll, ctx.filter, path), ctx.numeric_mode)
        tgt = _normalise_types(ctx.target.type_distribution(ctx.tgt_coll, ctx.filter, path), ctx.numeric_mode)
    except NotSupported:
        return Result(name, "aggregate", "types", INFO, detail={"skipped": "not supported by connector"})
    except Exception as exc:  # noqa: BLE001
        return Result(name, "aggregate", "types", ERROR, field=path, detail={"error": str(exc)})
    return Result(name, "aggregate", "types", PASS if src == tgt else FAIL, field=path,
                  source_value=_fmt(src), target_value=_fmt(tgt))


def _normalise_types(types: Dict[str, int], numeric_mode: str) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for t, n in types.items():
        if numeric_mode == "value" and t in _NUMERIC_TYPES:
            t = "number"
        out[t] = out.get(t, 0) + int(n)
    out.pop("missing", None)  # covered by the exists metric
    return out


def _fmt(types: Dict[str, int]) -> str:
    return ", ".join(f"{k}:{v}" for k, v in sorted(types.items()))

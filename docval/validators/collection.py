"""Collection level: document counts and index definitions."""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from ..normalize import canonical
from ..results import ERROR, FAIL, PASS, WARN, Result
from . import Context

_INDEX_OPTIONS = ("unique", "sparse", "partialFilterExpression", "expireAfterSeconds", "collation")


def run(ctx: Context) -> List[Result]:
    results = [_count(ctx)]
    if ctx.settings["collection"].get("compare_indexes", True):
        results.extend(_indexes(ctx))
    return results


def _count(ctx: Context) -> Result:
    name = ctx.spec.name
    try:
        src = ctx.source.count_documents(ctx.filter)
        tgt = ctx.target.count_documents(ctx.filter)
    except Exception as exc:  # noqa: BLE001
        return Result(name, "collection", "count", ERROR, detail={"error": str(exc)})
    ctx.cache["source_count"] = src
    ctx.cache["target_count"] = tgt
    return Result(
        name,
        "collection",
        "count",
        PASS if src == tgt else FAIL,
        source_value=str(src),
        target_value=str(tgt),
        difference=str(tgt - src),
    )


def _index_map(coll) -> Dict[Tuple, Dict[str, Any]]:
    out: Dict[Tuple, Dict[str, Any]] = {}
    for idx in coll.list_indexes():
        if idx.get("name") == "_id_":
            continue
        key = tuple((k, _direction(v)) for k, v in idx["key"].items())
        out[key] = {"name": idx.get("name"), **{o: idx[o] for o in _INDEX_OPTIONS if o in idx}}
    return out


def _direction(v: Any) -> Any:
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return int(v)
    return v


def _key_str(key: Tuple) -> str:
    return ", ".join(f"{f}:{d}" for f, d in key)


def _indexes(ctx: Context) -> List[Result]:
    name = ctx.spec.name
    try:
        src = _index_map(ctx.source)
        tgt = _index_map(ctx.target)
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "collection", "indexes", ERROR, detail={"error": str(exc)})]

    results: List[Result] = []
    for key, sopts in src.items():
        label = _key_str(key)
        if key not in tgt:
            results.append(Result(name, "collection", "index", FAIL, field=label,
                                  source_value=sopts["name"], target_value="<missing>"))
            continue
        topts = tgt[key]
        diffs = {
            o: {"source": sopts.get(o), "target": topts.get(o)}
            for o in _INDEX_OPTIONS
            if canonical(sopts.get(o)) != canonical(topts.get(o))
        }
        results.append(Result(name, "collection", "index", FAIL if diffs else PASS, field=label,
                              source_value=sopts["name"], target_value=topts["name"],
                              detail={"option_differences": diffs} if diffs else None))
    for key, topts in tgt.items():
        if key not in src:
            results.append(Result(name, "collection", "index", WARN, field=_key_str(key),
                                  source_value="<missing>", target_value=topts["name"],
                                  detail={"note": "index exists only in target"}))
    return results

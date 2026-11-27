"""Collection level: record counts and index definitions."""

from __future__ import annotations

from typing import List, Tuple

from ..connectors.base import NotSupported
from ..normalize import canonical
from ..results import ERROR, FAIL, INFO, PASS, WARN, Result
from . import Context


def run(ctx: Context) -> List[Result]:
    results = [_count(ctx)]
    if ctx.settings["collection"].get("compare_indexes", True):
        results.extend(_indexes(ctx))
    return results


def _count(ctx: Context) -> Result:
    name = ctx.src_coll
    try:
        src = ctx.source.count(ctx.src_coll, ctx.filter)
        tgt = ctx.target.count(ctx.tgt_coll, ctx.filter)
    except Exception as exc:  # noqa: BLE001
        return Result(name, "collection", "count", ERROR, detail={"error": str(exc)})
    ctx.cache["source_count"] = src
    ctx.cache["target_count"] = tgt
    return Result(name, "collection", "count", PASS if src == tgt else FAIL,
                  source_value=str(src), target_value=str(tgt), difference=str(tgt - src))


def _key_str(key: Tuple) -> str:
    return ", ".join(f"{f}:{d}" for f, d in key)


def _indexes(ctx: Context) -> List[Result]:
    name = ctx.src_coll
    try:
        src = ctx.source.indexes(ctx.src_coll)
        tgt = ctx.target.indexes(ctx.tgt_coll)
    except NotSupported:
        return [Result(name, "collection", "indexes", INFO, detail={"skipped": "not supported by connector"})]
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "collection", "indexes", ERROR, detail={"error": str(exc)})]

    results: List[Result] = []
    for key, sopts in src.items():
        label = _key_str(key)
        if key not in tgt:
            results.append(Result(name, "collection", "index", FAIL, field=label,
                                  source_value=sopts.get("name"), target_value="<missing>"))
            continue
        topts = tgt[key]
        options = (set(sopts) | set(topts)) - {"name"}
        diffs = {o: {"source": sopts.get(o), "target": topts.get(o)}
                 for o in sorted(options) if canonical(sopts.get(o)) != canonical(topts.get(o))}
        results.append(Result(name, "collection", "index", FAIL if diffs else PASS, field=label,
                              source_value=sopts.get("name"), target_value=topts.get("name"),
                              detail={"option_differences": diffs} if diffs else None))
    for key, topts in tgt.items():
        if key not in src:
            results.append(Result(name, "collection", "index", WARN, field=_key_str(key),
                                  source_value="<missing>", target_value=topts.get("name"),
                                  detail={"note": "index exists only in target"}))
    return results

"""Compat level: scan the *source* for data the target database will reject.

Runs before (or independently of) the migration; the target does not need to
contain data. The rules come from nosqldvt.rules for the target's type.
"""

from __future__ import annotations

import math
from typing import Dict, List

from ..normalize import display
from ..results import ERROR, FAIL, INFO, PASS, Result
from ..rules import RULES
from . import Context


def run(ctx: Context) -> List[Result]:
    name = ctx.src_coll
    rules = RULES.get(ctx.target.kind)
    if rules is None:
        return [Result(name, "compat", "rules", INFO, detail={"skipped": f"no compat rules for target type {ctx.target.kind!r}"})]
    cfg = ctx.settings.get("compat", {}) or {}
    max_details = int(cfg.get("max_violation_details", 100))

    counts: Dict[str, int] = {c: 0 for c in rules.CHECKS}
    examples: Dict[str, List[Dict[str, str]]] = {c: [] for c in rules.CHECKS}
    scanned = 0
    try:
        for rec in _iterate(ctx, cfg):
            scanned += 1
            for check, where in rules.violations(rec, cfg):
                counts[check] = counts.get(check, 0) + 1
                bucket = examples.setdefault(check, [])
                if len(bucket) < max_details:
                    bucket.append({ctx.source.key_label: display(ctx.source.key(rec)), "where": where})
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "compat", "scan", ERROR, detail={"error": str(exc), "scanned_before_error": scanned})]

    results = [Result(name, "compat", "scanned", PASS, source_value=str(scanned),
                      detail={"target_type": ctx.target.kind})]
    for check, n in counts.items():
        results.append(Result(name, "compat", check, FAIL if n else PASS, source_value=str(n),
                              detail={"examples": examples[check]} if n else None))
    return results


def _iterate(ctx: Context, cfg):
    rate = cfg.get("sample_rate")
    batch = 1000
    if rate:
        count = ctx.source.count(ctx.src_coll, ctx.filter)
        size = max(1, math.ceil(count * float(rate))) if count else 0
        return ctx.source.sample(ctx.src_coll, ctx.filter, size, batch) if size else iter(())
    return ctx.source.scan(ctx.src_coll, ctx.filter, batch)

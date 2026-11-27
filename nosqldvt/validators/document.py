"""Document level (DVT "row hash" validation).

The source collection is streamed once (fully, or as a random sample). Each
batch of source primary keys is looked up on the target (connector.fetch) and
every pair of records is compared by a canonical, field-order-independent
hash. Target lookups run on a thread pool, which is where the latency is.

Only key lookups are sent to the target, so no assumptions are made about the
target's sort order or range semantics for mixed key types.

An optional reverse pass streams target keys to find records that exist
only in the target. It is skipped automatically when the forward pass already
proves there can be none (every source document found and counts equal).
"""

from __future__ import annotations

import logging
import math
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Iterator, List, Optional, Set, Tuple

from ..normalize import display, doc_hash, field_diffs, id_key, remove_fields
from ..results import ERROR, FAIL, PASS, WARN, Result
from . import Context

log = logging.getLogger("nosqldvt.document")


@dataclass
class _Outcome:
    scanned: int = 0
    matched: int = 0
    mismatched: int = 0
    missing: int = 0
    known_dlq: int = 0
    found_keys: int = 0
    details: List[Result] = field(default_factory=list)


def run(ctx: Context) -> List[Result]:
    name = ctx.src_coll
    cfg = ctx.settings["document"]
    batch_size = int(cfg["batch_size"])
    workers = int(cfg["workers"])
    max_details = int(cfg["max_mismatch_details"])
    max_field_diffs = int(cfg.get("max_field_diffs", 10))

    try:
        sampled, source_iter, planned = _source_iterator(ctx, cfg, batch_size)
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "document", "documents", ERROR, detail={"error": str(exc)})]

    total = _Outcome()
    detail_budget = [max_details]

    def compare_batch(batch: List[Dict[str, Any]]) -> _Outcome:
        return _compare(ctx, batch, max_field_diffs)

    log_every = max(batch_size * 20, 10000)
    next_log = log_every
    try:
        for outcome in _run_batches(_batched(source_iter, batch_size), compare_batch, workers):
            _merge(total, outcome, detail_budget)
            if total.scanned >= next_log:
                next_log += log_every
                log.info("%s: %d documents compared%s", name, total.scanned, f" of ~{planned}" if planned else "")
    except Exception as exc:  # noqa: BLE001
        return [Result(name, "document", "documents", ERROR, detail={"error": str(exc), "scanned_before_error": total.scanned})]

    extra = 0
    extra_details: List[Result] = []
    extra_note: Optional[str] = None
    if cfg.get("check_extra_in_target", True) and not sampled:
        try:
            target_count = ctx.cache.get("target_count")
            if target_count is None:
                target_count = ctx.target.count(ctx.tgt_coll, ctx.filter)
            if total.missing == 0 and target_count == total.scanned:
                extra_note = "skipped: all source documents found and counts match"
            else:
                extra, extra_details = _extra_in_target(ctx, batch_size, workers, detail_budget)
        except Exception as exc:  # noqa: BLE001
            extra_details = [Result(name, "document", "extra_in_target", ERROR, detail={"error": str(exc)})]

    unexplained = total.mismatched + total.missing + extra
    summary_detail = {
        "mode": "sample" if sampled else "full",
        "scanned": total.scanned,
        "matched": total.matched,
        "mismatched": total.mismatched,
        "missing_in_target": total.missing,
        "known_dlq": total.known_dlq,
        "extra_in_target": extra,
        "numeric_mode": ctx.numeric_mode,
        "excluded_fields": list(ctx.exclude_fields),
    }
    if extra_note:
        summary_detail["extra_in_target_check"] = extra_note
    status = PASS if unexplained == 0 and total.known_dlq == 0 else (FAIL if unexplained else WARN)
    summary = Result(
        name,
        "document",
        "documents",
        status,
        source_value=str(total.scanned),
        target_value=str(total.matched),
        difference=f"mismatched={total.mismatched} missing={total.missing} extra={extra} dlq={total.known_dlq}",
        detail=summary_detail,
    )
    return [summary] + total.details + extra_details


def _source_iterator(ctx: Context, cfg: Dict[str, Any], batch_size: int) -> Tuple[bool, Iterator[Dict[str, Any]], Optional[int]]:
    rate, size = cfg.get("sample_rate"), cfg.get("sample_size")
    if rate or size:
        if size is None:
            count = ctx.cache.get("source_count")
            if count is None:
                count = ctx.source.count(ctx.src_coll, ctx.filter)
            size = max(1, math.ceil(count * float(rate))) if count else 0
        size = int(size)
        if size == 0:
            return True, iter(()), 0
        return True, ctx.source.sample(ctx.src_coll, ctx.filter, size, batch_size), size
    return False, ctx.source.scan(ctx.src_coll, ctx.filter, batch_size), ctx.cache.get("source_count")


def _batched(it: Iterable[Any], n: int) -> Iterator[List[Any]]:
    batch: List[Any] = []
    for item in it:
        batch.append(item)
        if len(batch) >= n:
            yield batch
            batch = []
    if batch:
        yield batch


def _run_batches(batches: Iterator[List[Any]], fn, workers: int) -> Iterator[Any]:
    """Run fn over batches with at most 2*workers in flight; yields results as they finish."""
    if workers <= 1:
        for b in batches:
            yield fn(b)
        return
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="nosqldvt") as pool:
        pending: Set[Future] = set()
        for b in batches:
            pending.add(pool.submit(fn, b))
            if len(pending) >= workers * 2:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for f in done:
                    yield f.result()
        for f in pending:
            yield f.result()


def _compare(ctx: Context, batch: List[Dict[str, Any]], max_field_diffs: int) -> _Outcome:
    name = ctx.src_coll
    label = ctx.source.key_label
    excluded = ctx.exclude_fields
    mode = ctx.numeric_mode
    out = _Outcome(scanned=len(batch))
    keys = [ctx.source.key(d) for d in batch]
    targets = {id_key(ctx.target.key(d)): d for d in ctx.target.fetch(ctx.tgt_coll, keys)}
    for src, k in zip(batch, keys):
        key = id_key(k)
        tgt = targets.get(key)
        if tgt is None:
            if ctx.dlq_ids is not None and key in ctx.dlq_ids:
                out.known_dlq += 1
                out.details.append(Result(name, "document", "known_dlq", WARN, field=label,
                                          source_value=display(k), target_value="<in DLQ>"))
            else:
                out.missing += 1
                out.details.append(Result(name, "document", "missing_in_target", FAIL, field=label,
                                          source_value=display(k), target_value="<missing>"))
            continue
        s = remove_fields(src, excluded)
        t = remove_fields(tgt, excluded)
        if doc_hash(s, mode) == doc_hash(t, mode):
            out.matched += 1
            continue
        out.mismatched += 1
        diffs = field_diffs(s, t, mode, limit=max_field_diffs)
        out.details.append(Result(
            name, "document", "mismatch", FAIL, field=label,
            source_value=display(k), target_value=display(ctx.target.key(tgt)),
            difference=", ".join(p for p, _, _ in diffs),
            detail={"fields": [{"path": p, "source": display(a), "target": display(b)} for p, a, b in diffs]},
        ))
    return out


def _merge(total: _Outcome, part: _Outcome, budget: List[int]) -> None:
    total.scanned += part.scanned
    total.matched += part.matched
    total.mismatched += part.mismatched
    total.missing += part.missing
    total.known_dlq += part.known_dlq
    take = part.details[: max(0, budget[0])]
    total.details.extend(take)
    budget[0] -= len(take)


def _extra_in_target(ctx: Context, batch_size: int, workers: int, budget: List[int]) -> Tuple[int, List[Result]]:
    name = ctx.src_coll
    label = ctx.target.key_label

    def check(keys: List[Any]) -> List[Any]:
        present = {id_key(ctx.source.key(d)) for d in ctx.source.fetch(ctx.src_coll, keys)}
        return [k for k in keys if id_key(k) not in present]

    extra = 0
    details: List[Result] = []
    for missing in _run_batches(_batched(ctx.target.scan_keys(ctx.tgt_coll, ctx.filter, batch_size), batch_size), check, workers):
        extra += len(missing)
        for k in missing:
            if budget[0] <= 0:
                break
            details.append(Result(name, "document", "extra_in_target", FAIL, field=label,
                                  source_value="<missing>", target_value=display(k)))
            budget[0] -= 1
    return extra, details

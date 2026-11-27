"""Orchestrates a validation run across collections and levels."""

from __future__ import annotations

import datetime as _dt
import logging
import uuid
from typing import Iterable, List, Optional, Set

from .config import VALID_LEVELS, Config
from .connectors import ConnectorFactory, create
from .dlq import load_dlq_ids
from .results import ERROR, FAIL, Result, RunSummary
from .validators import Context, aggregate, collection, compat, document

log = logging.getLogger("nosqldvt")

_VALIDATORS = {
    "compat": compat.run,
    "collection": collection.run,
    "aggregate": aggregate.run,
    "document": document.run,
}


def run(
    config: Config,
    connector_factory: ConnectorFactory = create,
    only_collections: Optional[Iterable[str]] = None,
    only_levels: Optional[Iterable[str]] = None,
    run_id: Optional[str] = None,
) -> RunSummary:
    started = _dt.datetime.now(_dt.timezone.utc)
    summary = RunSummary(run_id=run_id or uuid.uuid4().hex[:12], started=started)

    source = connector_factory(config.source)
    target = connector_factory(config.target)
    try:
        _run(config, source, target, summary, only_collections, only_levels)
    finally:
        source.close()
        target.close()

    for r in summary.results:
        r.run_id = summary.run_id
        r.run_ts = started.isoformat()
        r.source_name = config.source.name
        r.target_name = config.target.name
        r.database = config.source.database
    return summary


def _run(config, source, target, summary, only_collections, only_levels) -> None:
    specs = config.resolve_collections(source.list_collections())
    if only_collections:
        wanted = set(only_collections)
        specs = [s for s in specs if s.name in wanted]
        for m in sorted(wanted - {s.name for s in specs}):
            summary.results.append(Result(m, "collection", "config", ERROR, detail={"error": "collection not in config"}))

    dlq_ids: Optional[Set[str]] = None
    if config.dlq and config.dlq.get("path"):
        dlq_ids = load_dlq_ids(config.dlq["path"], config.dlq.get("id_field", "auto"))

    level_filter = list(only_levels) if only_levels else None
    target_names = set(target.list_collections())

    for spec in specs:
        levels = [lvl for lvl in VALID_LEVELS if lvl in (level_filter or spec.levels)]
        ctx = Context(source=source, target=target, spec=spec, dlq_ids=dlq_ids)
        log.info("validating %s -> %s: %s", spec.name, spec.target_name, ", ".join(levels))
        rows: List[Result] = []
        if spec.target_name not in target_names and any(lvl != "compat" for lvl in levels):
            rows.append(Result(spec.name, "collection", "exists_in_target", FAIL,
                               source_value="present", target_value="<missing>"))
        for level in levels:
            try:
                rows.extend(_VALIDATORS[level](ctx))
            except Exception as exc:  # noqa: BLE001 - never let one level abort the run
                log.exception("%s/%s failed", spec.name, level)
                rows.append(Result(spec.name, level, "run", ERROR, detail={"error": str(exc)}))
        for r in rows:
            r.target_collection = spec.target_name
        summary.results.extend(rows)

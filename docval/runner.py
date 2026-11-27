"""Orchestrates a validation run across collections and levels."""

from __future__ import annotations

import datetime as _dt
import logging
import uuid
from typing import Iterable, List, Optional, Set

from .config import Config, VALID_LEVELS
from .connections import ClientFactory, default_client_factory
from .dlq import load_dlq_ids
from .results import ERROR, Result, RunSummary
from .validators import Context, aggregate, collection, compat, document

log = logging.getLogger("docval")

_VALIDATORS = {
    "compat": compat.run,
    "collection": collection.run,
    "aggregate": aggregate.run,
    "document": document.run,
}


def run(
    config: Config,
    client_factory: ClientFactory = default_client_factory,
    only_collections: Optional[Iterable[str]] = None,
    only_levels: Optional[Iterable[str]] = None,
    run_id: Optional[str] = None,
) -> RunSummary:
    started = _dt.datetime.now(_dt.timezone.utc)
    summary = RunSummary(run_id=run_id or uuid.uuid4().hex[:12], started=started)

    src_client = client_factory(config.source)
    tgt_client = client_factory(config.target)
    src_db = src_client[config.source.database]
    tgt_db = tgt_client[config.target.database]

    specs = config.resolve_collections(src_db.list_collection_names())
    if only_collections:
        wanted = set(only_collections)
        specs = [s for s in specs if s.name in wanted]
        missing = wanted - {s.name for s in specs}
        for m in sorted(missing):
            summary.results.append(Result(m, "collection", "config", ERROR, detail={"error": "collection not in config"}))

    dlq_ids: Optional[Set[str]] = None
    if config.dlq and config.dlq.get("path"):
        dlq_ids = load_dlq_ids(config.dlq["path"], config.dlq.get("id_field", "auto"))

    level_filter = list(only_levels) if only_levels else None
    target_names = set(tgt_db.list_collection_names())

    for spec in specs:
        levels = [lvl for lvl in VALID_LEVELS if lvl in (level_filter or spec.levels)]
        ctx = Context(source=src_db[spec.name], target=tgt_db[spec.target_name], spec=spec, dlq_ids=dlq_ids)
        log.info("validating %s -> %s: %s", spec.name, spec.target_name, ", ".join(levels))
        rows: List[Result] = []
        if spec.target_name not in target_names and any(lvl != "compat" for lvl in levels):
            rows.append(Result(spec.name, "collection", "exists_in_target", "fail",
                               source_value="present", target_value="<missing>"))
        for level in levels:
            try:
                rows.extend(_VALIDATORS[level](ctx))
            except Exception as exc:  # noqa: BLE001 - never let one level abort the run
                log.exception("%s/%s failed", spec.name, level)
                rows.append(Result(spec.name, level, "run", ERROR, detail={"error": str(exc)}))
        for r in rows:
            r.run_id = summary.run_id
            r.run_ts = started.isoformat()
            r.source_name = config.source.name
            r.target_name = config.target.name
            r.database = config.source.database
            r.target_collection = spec.target_name
        summary.results.extend(rows)

    for r in summary.results:  # config errors added before the loop
        r.run_id = r.run_id or summary.run_id
        r.run_ts = r.run_ts or started.isoformat()
        r.source_name = r.source_name or config.source.name
        r.target_name = r.target_name or config.target.name
        r.database = r.database or config.source.database
    return summary

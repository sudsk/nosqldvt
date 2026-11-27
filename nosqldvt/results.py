"""Validation result rows (one schema for console, files and BigQuery)."""

from __future__ import annotations

import datetime as _dt
import json
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional

PASS = "pass"
FAIL = "fail"
WARN = "warn"
ERROR = "error"
INFO = "info"


@dataclass
class Result:
    collection: str
    validation_type: str  # compat | collection | aggregate | document
    check: str
    status: str
    field: Optional[str] = None
    source_value: Optional[str] = None
    target_value: Optional[str] = None
    difference: Optional[str] = None
    detail: Optional[Dict[str, Any]] = None
    # Filled in by the runner
    run_id: str = ""
    run_ts: str = ""
    source_name: str = ""
    target_name: str = ""
    database: str = ""
    target_collection: str = ""

    def to_row(self) -> Dict[str, Any]:
        row = asdict(self)
        row["detail"] = json.dumps(self.detail, default=str) if self.detail else None
        return row


BIGQUERY_SCHEMA = [
    ("run_id", "STRING"),
    ("run_ts", "TIMESTAMP"),
    ("source_name", "STRING"),
    ("target_name", "STRING"),
    ("database", "STRING"),
    ("collection", "STRING"),
    ("target_collection", "STRING"),
    ("validation_type", "STRING"),
    ("check", "STRING"),
    ("field", "STRING"),
    ("source_value", "STRING"),
    ("target_value", "STRING"),
    ("difference", "STRING"),
    ("status", "STRING"),
    ("detail", "STRING"),
]


@dataclass
class RunSummary:
    run_id: str
    started: _dt.datetime
    results: List[Result] = field(default_factory=list)

    def counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for r in self.results:
            out[r.status] = out.get(r.status, 0) + 1
        return out

    @property
    def ok(self) -> bool:
        return not any(r.status in (FAIL, ERROR) for r in self.results)


def as_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    from .normalize import display

    return display(value)

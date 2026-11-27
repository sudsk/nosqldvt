"""Result writers: console, jsonl, csv and BigQuery."""

from __future__ import annotations

import csv
import json
import sys
from typing import Any, Dict, List, TextIO

from .results import BIGQUERY_SCHEMA, ERROR, FAIL, PASS, WARN, Result, RunSummary

_COLUMNS = [name for name, _ in BIGQUERY_SCHEMA]


class Writer:
    def write(self, summary: RunSummary) -> None:  # pragma: no cover - interface
        raise NotImplementedError


class ConsoleWriter(Writer):
    def __init__(self, stream: TextIO = sys.stdout, show_passes: bool = True, max_rows: int = 500):
        self.stream = stream
        self.show_passes = show_passes
        self.max_rows = max_rows

    def write(self, summary: RunSummary) -> None:
        rows = [r for r in summary.results if self.show_passes or r.status != PASS]
        headers = ["collection", "type", "check", "field", "source", "target", "status"]
        table = [
            [
                r.collection,
                r.validation_type,
                r.check,
                r.field or "",
                _clip(r.source_value),
                _clip(r.target_value),
                r.status.upper(),
            ]
            for r in rows[: self.max_rows]
        ]
        widths = [max([len(h)] + [len(row[i]) for row in table]) for i, h in enumerate(headers)]
        line = "  ".join(h.ljust(w) for h, w in zip(headers, widths))
        out = self.stream
        out.write(f"\nnosqldvt run {summary.run_id}\n")
        out.write(line + "\n" + "  ".join("-" * w for w in widths) + "\n")
        for row in table:
            out.write("  ".join(c.ljust(w) for c, w in zip(row, widths)) + "\n")
        if len(rows) > self.max_rows:
            out.write(f"... {len(rows) - self.max_rows} more rows (see file/BigQuery output)\n")
        counts = summary.counts()
        out.write(
            "\nSummary: "
            + ", ".join(f"{k}={counts.get(k, 0)}" for k in (PASS, FAIL, WARN, ERROR))
            + ("  -> OK\n" if summary.ok else "  -> FAILED\n")
        )


def _clip(value: Any, width: int = 40) -> str:
    text = "" if value is None else str(value)
    text = text.replace("\n", " ")
    return text if len(text) <= width else text[: width - 3] + "..."


class JsonlWriter(Writer):
    def __init__(self, path: str):
        self.path = path

    def write(self, summary: RunSummary) -> None:
        with open(self.path, "a", encoding="utf-8") as fh:
            for r in summary.results:
                fh.write(json.dumps(r.to_row(), default=str) + "\n")


class CsvWriter(Writer):
    def __init__(self, path: str):
        self.path = path

    def write(self, summary: RunSummary) -> None:
        import os

        new = not os.path.exists(self.path) or os.path.getsize(self.path) == 0
        with open(self.path, "a", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=_COLUMNS)
            if new:
                w.writeheader()
            for r in summary.results:
                w.writerow({k: v for k, v in r.to_row().items() if k in _COLUMNS})


class BigQueryWriter(Writer):
    """Appends results to a BigQuery table, creating it (day-partitioned on run_ts) if needed."""

    def __init__(self, table: str, project: str = None, location: str = None):
        self.table = table
        self.project = project
        self.location = location

    def write(self, summary: RunSummary) -> None:
        try:
            from google.cloud import bigquery
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError("BigQuery output needs: pip install 'nosqldvt[bigquery]'") from exc

        client = bigquery.Client(project=self.project, location=self.location)
        schema = [bigquery.SchemaField(n, t) for n, t in BIGQUERY_SCHEMA]
        table = bigquery.Table(self.table, schema=schema)
        table.time_partitioning = bigquery.TimePartitioning(field="run_ts")
        client.create_table(table, exists_ok=True)
        rows: List[Dict[str, Any]] = [{k: v for k, v in r.to_row().items() if k in _COLUMNS} for r in summary.results]
        if not rows:
            return
        job = client.load_table_from_json(
            rows,
            self.table,
            job_config=bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_APPEND"),
        )
        job.result()


def build_writers(outputs: List[Dict[str, Any]]) -> List[Writer]:
    writers: List[Writer] = []
    for spec in outputs:
        kind = (spec.get("type") or "").lower()
        if kind == "console":
            writers.append(ConsoleWriter(show_passes=spec.get("show_passes", True), max_rows=spec.get("max_rows", 500)))
        elif kind == "jsonl":
            writers.append(JsonlWriter(spec["path"]))
        elif kind == "csv":
            writers.append(CsvWriter(spec["path"]))
        elif kind == "bigquery":
            writers.append(BigQueryWriter(spec["table"], spec.get("project"), spec.get("location")))
        else:
            raise ValueError(f"unknown output type: {spec.get('type')!r}")
    return writers

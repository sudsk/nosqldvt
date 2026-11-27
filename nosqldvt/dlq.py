"""Load document _ids from the migration Dataflow dead-letter queue (DLQ).

Google's Mongo -> Firestore migration (Datastream -> GCS -> Dataflow) writes
records it could not apply under a DLQ path as timestamped folders of JSON
records. nosqldvt reads every *.json / *.jsonl file under that path (local
directory or gs://) and extracts each record's _id so that documents missing
from the target because of a known DLQ entry are reported as `known_dlq`
instead of unexplained `missing_in_target`.

The record layout is not formally documented, so the _id location is
configurable (`id_field`, dotted path). With id_field: auto, nosqldvt tries a
few common locations and finally searches the record for the first `_id` key.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Iterator, Optional, Set

from bson import json_util

from .normalize import id_key

log = logging.getLogger("nosqldvt.dlq")

_AUTO_PATHS = ("_id", "payload._id", "document._id", "data._id", "fullDocument._id", "documentKey._id", "id")


def load_dlq_ids(path: str, id_field: str = "auto") -> Set[str]:
    ids: Set[str] = set()
    bad = 0
    for text in _read_texts(path):
        for record in _records(text):
            value = _extract(record, id_field)
            if value is None:
                bad += 1
                continue
            ids.add(id_key(value))
    if bad:
        log.warning("DLQ: %d record(s) without a recognisable _id (set dlq.id_field)", bad)
    log.info("DLQ: loaded %d document id(s) from %s", len(ids), path)
    return ids


def _read_texts(path: str) -> Iterator[str]:
    if path.startswith("gs://"):
        try:
            from google.cloud import storage
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError("gs:// DLQ paths need: pip install 'nosqldvt[gcs]'") from exc
        bucket_name, _, prefix = path[5:].partition("/")
        client = storage.Client()
        for blob in client.list_blobs(bucket_name, prefix=prefix):
            if blob.name.endswith((".json", ".jsonl")):
                yield blob.download_as_text()
        return
    for root, _dirs, files in os.walk(path):
        for name in sorted(files):
            if name.endswith((".json", ".jsonl")):
                with open(os.path.join(root, name), "r", encoding="utf-8") as fh:
                    yield fh.read()


def _records(text: str) -> Iterator[Any]:
    text = text.strip()
    if not text:
        return
    try:
        parsed = json_util.loads(text)
        if isinstance(parsed, list):
            yield from parsed
        else:
            yield parsed
        return
    except (ValueError, json.JSONDecodeError):
        pass
    for line in text.splitlines():
        line = line.strip()
        if line:
            try:
                yield json_util.loads(line)
            except (ValueError, json.JSONDecodeError):
                continue


def _get(record: Any, dotted: str) -> Any:
    node = record
    for part in dotted.split("."):
        if isinstance(node, str):
            try:  # payloads are sometimes JSON-encoded strings
                node = json_util.loads(node)
            except (ValueError, json.JSONDecodeError):
                return None
        if not isinstance(node, dict) or part not in node:
            return None
        node = node[part]
    return node


def _find_id(node: Any, depth: int = 0) -> Optional[Any]:
    if depth > 6:
        return None
    if isinstance(node, dict):
        if "_id" in node:
            return node["_id"]
        for v in node.values():
            found = _find_id(v, depth + 1)
            if found is not None:
                return found
    elif isinstance(node, list):
        for v in node:
            found = _find_id(v, depth + 1)
            if found is not None:
                return found
    elif isinstance(node, str) and node.startswith("{"):
        try:
            return _find_id(json_util.loads(node), depth + 1)
        except (ValueError, json.JSONDecodeError):
            return None
    return None


def _extract(record: Any, id_field: str) -> Any:
    if id_field and id_field != "auto":
        return _get(record, id_field)
    for p in _AUTO_PATHS:
        v = _get(record, p)
        if v is not None:
            return v
    return _find_id(record)

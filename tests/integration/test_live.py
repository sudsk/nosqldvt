"""Integration tests against real databases.

Skipped unless both URIs are set:

  NOSQLDVT_IT_SOURCE_URI   MongoDB source, e.g. mongodb://localhost:27017
  NOSQLDVT_IT_TARGET_URI   target, e.g. Firestore with MongoDB compatibility
                           (CI uses a second MongoDB as a stand-in)

Optional:
  NOSQLDVT_IT_TARGET_TYPE  connector type of the target (default: firestore)
  NOSQLDVT_IT_SOURCE_DB    default: from the URI, else nosqldvt_it
  NOSQLDVT_IT_TARGET_DB    default: from the URI, else the source database
  NOSQLDVT_IT_N            number of seeded orders (default 200)
  NOSQLDVT_IT_KEEP=1       keep the seeded collections for inspection

Each run seeds collections with a unique prefix, injects known defects
(see nosqldvt.demo) and asserts that nosqldvt reports exactly those, and
nothing for the differences that are not real (field order, int32 vs int64,
excluded fields). Any `error` row means the target rejected an operation
nosqldvt uses, which is the main thing to learn from a Firestore run.
"""

from __future__ import annotations

import json
import os
import uuid

import pytest
import yaml
from pymongo import MongoClient
from pymongo.uri_parser import parse_uri

from nosqldvt import demo, runner
from nosqldvt.cli import main
from nosqldvt.config import load_config_dict
from nosqldvt.results import ERROR, FAIL, INFO, PASS

SOURCE_URI = os.environ.get("NOSQLDVT_IT_SOURCE_URI")
TARGET_URI = os.environ.get("NOSQLDVT_IT_TARGET_URI")

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not (SOURCE_URI and TARGET_URI), reason="NOSQLDVT_IT_SOURCE_URI / NOSQLDVT_IT_TARGET_URI not set"),
]


def _db_from_uri(uri):
    try:
        return parse_uri(uri).get("database")
    except Exception:  # noqa: BLE001
        return None


@pytest.fixture(scope="module")
def live(tmp_path_factory):
    source_db = os.environ.get("NOSQLDVT_IT_SOURCE_DB") or _db_from_uri(SOURCE_URI) or "nosqldvt_it"
    target_db = os.environ.get("NOSQLDVT_IT_TARGET_DB") or _db_from_uri(TARGET_URI) or source_db
    target_type = os.environ.get("NOSQLDVT_IT_TARGET_TYPE", "firestore")
    n = int(os.environ.get("NOSQLDVT_IT_N", "200"))

    src_client = MongoClient(SOURCE_URI, appname="nosqldvt-it")
    tgt_client = MongoClient(TARGET_URI, appname="nosqldvt-it", retryWrites=False)
    src, tgt = src_client[source_db], tgt_client[target_db]

    prefix = f"it_{uuid.uuid4().hex[:8]}"
    dlq_dir = str(tmp_path_factory.mktemp("dlq"))
    seeded = demo.seed(src, tgt, prefix=prefix, n=n, dlq_dir=dlq_dir)
    raw = demo.config_dict(seeded, SOURCE_URI, source_db, TARGET_URI, target_db, target_type)
    summary = runner.run(load_config_dict(raw))
    try:
        yield {"seeded": seeded, "summary": summary, "raw": raw}
    finally:
        if os.environ.get("NOSQLDVT_IT_KEEP") != "1":
            demo.cleanup(src, tgt, seeded)
        src_client.close()
        tgt_client.close()


def _rows(summary, collection, vtype=None, check=None):
    return [r for r in summary.results
            if r.collection == collection
            and (vtype is None or r.validation_type == vtype)
            and (check is None or r.check == check)]


def test_target_supports_every_operation(live):
    errors = [r.to_row() for r in live["summary"].results if r.status == ERROR]
    assert not errors, "operations failed (likely unsupported by the target):\n" + json.dumps(errors, indent=2, default=str)


def test_orders_document_level_finds_exactly_the_injected_defects(live):
    s = live["seeded"]
    doc = _rows(live["summary"], s.orders, "document", "documents")[0]
    got = {k: doc.detail[k] for k in s.expected_orders}
    assert got == s.expected_orders, doc.detail
    assert doc.status == FAIL


def test_orders_mismatch_is_the_changed_field_only(live):
    s = live["seeded"]
    mismatches = _rows(live["summary"], s.orders, "document", "mismatch")
    assert len(mismatches) == 1
    assert mismatches[0].difference == "status"


def test_orders_known_dlq_and_missing_are_separated(live):
    s = live["seeded"]
    assert len(_rows(live["summary"], s.orders, "document", "known_dlq")) == 1
    assert len(_rows(live["summary"], s.orders, "document", "missing_in_target")) == 1
    assert len(_rows(live["summary"], s.orders, "document", "extra_in_target")) == 1


def test_orders_count_differs(live):
    s = live["seeded"]
    count = _rows(live["summary"], s.orders, "collection", "count")[0]
    assert (count.source_value, count.target_value, count.status) == (str(s.n), str(s.n - 1), FAIL)


def test_customers_identical_data_passes_every_level(live):
    s = live["seeded"]
    rows = _rows(live["summary"], s.customers)
    bad = [r.to_row() for r in rows if r.status not in (PASS, INFO)]
    assert rows and not bad, json.dumps(bad, indent=2, default=str)
    assert any(r.validation_type == "aggregate" and r.check == "types" for r in rows)
    if s.indexes_created:
        index = [r for r in rows if r.check == "index"]
        assert index and all(r.status == PASS for r in index)


def test_compat_flags_each_rule_once(live):
    s = live["seeded"]
    rows = {r.check: r for r in _rows(live["summary"], s.legacy, "compat")}
    if "rules" in rows:  # target type without compat rules
        assert rows["rules"].status == INFO
        return
    assert rows["scanned"].source_value == "6"
    got = {check: int(rows[check].source_value) for check in s.expected_compat}
    assert got == s.expected_compat


def test_sampling_on_clean_collection(live):
    s = live["seeded"]
    raw = dict(live["raw"])
    raw["collections"] = [{"name": s.customers, "levels": ["document"], "document": {"sample_size": 10}}]
    raw.pop("dlq", None)
    summary = runner.run(load_config_dict(raw))
    doc = _rows(summary, s.customers, "document", "documents")[0]
    assert doc.status == PASS and doc.detail["mode"] == "sample" and doc.detail["scanned"] == 10


def test_cli_exit_code_and_jsonl(live, tmp_path):
    s = live["seeded"]
    raw = dict(live["raw"])
    results = tmp_path / "results.jsonl"
    raw["output"] = [{"type": "jsonl", "path": str(results)}]
    raw["collections"] = [{"name": s.orders, "levels": ["collection", "document"]}]
    cfg = tmp_path / "it.yaml"
    cfg.write_text(yaml.safe_dump(raw))
    assert main(["run", "-c", str(cfg), "--run-id", "it-cli"]) == 1  # defects -> non-zero
    rows = [json.loads(line) for line in results.read_text().splitlines()]
    assert rows and all(r["run_id"] == "it-cli" for r in rows)
    assert any(r["check"] == "mismatch" for r in rows)


def test_clean_run_exits_zero(live, tmp_path):
    s = live["seeded"]
    raw = dict(live["raw"])
    raw["collections"] = [{"name": s.customers, "levels": ["collection", "document"]}]
    raw["output"] = [{"type": "console", "show_passes": False}]
    cfg = tmp_path / "ok.yaml"
    cfg.write_text(yaml.safe_dump(raw))
    assert main(["run", "-c", str(cfg)]) == 0

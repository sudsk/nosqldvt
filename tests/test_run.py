import datetime as dt
import json

from bson import DBRef, Int64, ObjectId

from nosqldvt import runner
from nosqldvt.results import ERROR, FAIL, PASS, WARN


def _seed(db, n=10):
    docs = [
        {"_id": ObjectId(), "sku": f"S{i}", "qty": i, "price": i * 1.5, "meta": {"tags": ["a", "b"], "w": i}}
        for i in range(n)
    ]
    db.orders.insert_many(docs)
    return docs


def _by(summary, vtype, check, field=None):
    return [r for r in summary.results if r.validation_type == vtype and r.check == check and (field is None or r.field == field)]


def test_identical_collections_pass(env):
    build, src, tgt, factory = env
    docs = _seed(src)
    tgt.orders.insert_many([dict(d) for d in docs])
    summary = runner.run(build(collections=["orders"]), connector_factory=factory)
    assert summary.ok, [r for r in summary.results if r.status != PASS]
    doc = _by(summary, "document", "documents")[0]
    assert doc.detail["matched"] == 10
    assert doc.detail["extra_in_target_check"].startswith("skipped")


def test_field_order_and_numeric_width_are_not_differences(env):
    build, src, tgt, factory = env
    src.orders.insert_one({"_id": 1, "a": 1, "b": 2.0})
    tgt.orders.insert_one({"_id": Int64(1), "b": 2, "a": Int64(1)})
    summary = runner.run(build(collections=["orders"]), connector_factory=factory)
    assert summary.ok, [r.to_row() for r in summary.results if r.status != PASS]


def test_detects_mismatch_missing_and_extra(env):
    build, src, tgt, factory = env
    docs = _seed(src)
    copies = [dict(d) for d in docs]
    copies[0]["qty"] = 999  # mismatch
    del copies[1]  # missing in target
    tgt.orders.insert_many(copies)
    tgt.orders.insert_one({"_id": ObjectId(), "sku": "EXTRA", "qty": 1})  # extra in target

    summary = runner.run(build(collections=["orders"], defaults={"levels": ["collection", "document"]}), connector_factory=factory)
    assert not summary.ok
    doc = _by(summary, "document", "documents")[0]
    assert doc.status == FAIL
    assert doc.detail["mismatched"] == 1
    assert doc.detail["missing_in_target"] == 1
    assert doc.detail["extra_in_target"] == 1
    mismatch = _by(summary, "document", "mismatch")[0]
    assert mismatch.difference == "qty"
    # counts happen to be equal (10 vs 10) yet document level still catches it
    assert _by(summary, "collection", "count")[0].status == PASS


def test_aggregate_level_detects_type_drift_and_sum(env):
    build, src, tgt, factory = env
    src.orders.insert_many([{"_id": i, "qty": i, "code": str(i)} for i in range(5)])
    tgt.orders.insert_many([{"_id": i, "qty": i, "code": i} for i in range(4)] + [{"_id": 4, "qty": 40, "code": "4"}])
    summary = runner.run(build(collections=["orders"], defaults={"levels": ["aggregate"]}), connector_factory=factory)
    assert _by(summary, "aggregate", "sum", "qty")[0].status == FAIL
    assert _by(summary, "aggregate", "types", "code")[0].status == FAIL
    assert _by(summary, "aggregate", "exists", "qty")[0].status == PASS


def test_exclude_fields(env):
    build, src, tgt, factory = env
    src.orders.insert_one({"_id": 1, "a": 1, "audit": {"ts": 1, "by": "x"}})
    tgt.orders.insert_one({"_id": 1, "a": 1, "audit": {"ts": 2, "by": "x"}})
    cfg = build(collections=[{"name": "orders", "exclude_fields": ["audit.ts"]}])
    summary = runner.run(cfg, connector_factory=factory)
    assert summary.ok, [r.to_row() for r in summary.results if r.status != PASS]


def test_filter_and_target_name(env):
    build, src, tgt, factory = env
    src.orders.insert_many([{"_id": i, "status": "draft" if i % 2 else "paid"} for i in range(6)])
    tgt.orders_v2.insert_many([{"_id": i, "status": "paid"} for i in range(0, 6, 2)])
    cfg = build(collections=[{"name": "orders", "target_name": "orders_v2", "filter": {"status": "paid"}}],
                defaults={"levels": ["collection", "document"]})
    summary = runner.run(cfg, connector_factory=factory)
    assert summary.ok, [r.to_row() for r in summary.results if r.status != PASS]
    assert _by(summary, "collection", "count")[0].source_value == "3"


def test_sampling(env):
    build, src, tgt, factory = env
    docs = _seed(src, 50)
    tgt.orders.insert_many([dict(d) for d in docs])
    cfg = build(collections=["orders"], defaults={"levels": ["document"], "document": {"sample_rate": 0.2}})
    summary = runner.run(cfg, connector_factory=factory)
    doc = _by(summary, "document", "documents")[0]
    assert doc.status == PASS
    assert doc.detail["mode"] == "sample"
    assert doc.detail["scanned"] == 10


def test_dlq_known_ids_are_warnings(env, tmp_path):
    build, src, tgt, factory = env
    docs = _seed(src, 4)
    tgt.orders.insert_many([dict(d) for d in docs[1:]])
    dlq_dir = tmp_path / "dlq" / "2026-11-27T10"
    dlq_dir.mkdir(parents=True)
    (dlq_dir / "errors.json").write_text(
        json.dumps({"error": "too large", "payload": {"_id": {"$oid": str(docs[0]["_id"])}}}) + "\n"
    )
    cfg = build(collections=["orders"], defaults={"levels": ["document"]}, dlq={"path": str(tmp_path / "dlq")})
    summary = runner.run(cfg, connector_factory=factory)
    doc = _by(summary, "document", "documents")[0]
    assert doc.status == WARN
    assert doc.detail["known_dlq"] == 1 and doc.detail["missing_in_target"] == 0
    assert summary.ok  # warnings do not fail the run


def test_index_comparison(env):
    build, src, tgt, factory = env
    src.orders.insert_one({"_id": 1, "sku": "a"})
    tgt.orders.insert_one({"_id": 1, "sku": "a"})
    src.orders.create_index("sku", unique=True)
    src.orders.create_index([("qty", -1)])
    tgt.orders.create_index("sku")  # not unique
    summary = runner.run(build(collections=["orders"], defaults={"levels": ["collection"]}), connector_factory=factory)
    idx = {r.field: r for r in _by(summary, "collection", "index")}
    assert idx["sku:1"].status == FAIL and "unique" in idx["sku:1"].detail["option_differences"]
    assert idx["qty:-1"].status == FAIL and idx["qty:-1"].target_value == "<missing>"


def test_compat_scan(env):
    build, src, tgt, factory = env
    src.orders.insert_many([
        {"_id": 1, "ok": True},
        {"_id": dt.datetime(2026, 1, 1), "bad_id_type": 1},
        {"_id": 3, "": "empty name"},
        {"_id": 4, "__name__": "reserved"},
        {"_id": 5, "ref": DBRef("other", 1)},
        {"_id": 6, "deep": _nest(25)},
    ])
    summary = runner.run(build(collections=["orders"], defaults={"levels": ["compat"]}), connector_factory=factory)
    status = {r.check: r for r in summary.results if r.validation_type == "compat"}
    assert status["scanned"].source_value == "6"
    for check in ("id_type", "field_name_empty", "field_name_reserved", "unsupported_type", "nesting_depth"):
        assert status[check].status == FAIL, check
        assert status[check].source_value == "1", check
    assert status["doc_size"].status == PASS


def _nest(depth):
    node = {"leaf": 1}
    for _ in range(depth):
        node = {"n": node}
    return node


def test_wildcard_and_missing_target_collection(env):
    build, src, tgt, factory = env
    src.a.insert_one({"_id": 1})
    src.b.insert_one({"_id": 1})
    tgt.a.insert_one({"_id": 1})
    summary = runner.run(build(collections=["*"], defaults={"levels": ["collection"]}), connector_factory=factory)
    assert {r.collection for r in summary.results} == {"a", "b"}
    assert _by(summary, "collection", "exists_in_target")[0].collection == "b"
    assert not summary.ok


def test_target_error_is_reported_not_raised(env):
    build, src, tgt, factory = env
    src.orders.insert_one({"_id": 1, "a": 1})
    tgt.orders.insert_one({"_id": 1, "a": 1})
    cfg = build(collections=["orders"], defaults={"levels": ["collection"]})

    class Boom(Exception):
        pass

    real = tgt.orders.count_documents
    try:
        tgt.orders.__class__.count_documents = lambda self, *a, **k: (_ for _ in ()).throw(Boom("unsupported"))
        summary = runner.run(cfg, connector_factory=factory)
    finally:
        tgt.orders.__class__.count_documents = real.__func__
    assert _by(summary, "collection", "count")[0].status == ERROR

"""Seed a source and target with known differences, for integration tests and demos.

    nosqldvt demo seed    --source-uri ... --target-uri ... [--prefix demo] [--config demo.yaml]
    nosqldvt run -c demo.yaml           # should report exactly the injected defects
    nosqldvt demo cleanup --source-uri ... --target-uri ... [--prefix demo]

Collections (all prefixed):
  <prefix>_orders     N documents. The target copy has every document's fields
                      in reverse order, `qty` widened to int64 on even rows and
                      a different `synced_at` (excluded in the config); none of
                      these should be reported. Injected defects:
                        * 1 changed field            -> mismatch (status)
                        * 1 deleted document         -> missing_in_target
                        * 1 deleted document in DLQ  -> known_dlq
                        * 1 target-only document     -> extra_in_target
  <prefix>_customers  identical apart from field order -> everything passes
  <prefix>_legacy     source only, for the compat level: one clean document and
                      one document per Firestore rule violation

Optional BSON types (Decimal128, Binary) are probed against the target first
and left out of the data if the target rejects them.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from bson import Binary, DBRef, Decimal128, Int64, ObjectId
from pymongo.database import Database

MISMATCH_ROW = 3
MISSING_ROW = 5
DLQ_ROW = 7

_OPTIONAL_TYPES = {
    "amount_dec": lambda i: Decimal128(f"{i}.25"),
    "blob": lambda i: Binary(bytes([i % 256, 1, 2, 3])),
}


@dataclass
class Seeded:
    prefix: str
    n: int
    orders: str
    customers: str
    legacy: str
    dlq_path: str
    dropped_types: List[str] = field(default_factory=list)
    indexes_created: bool = False
    notes: List[str] = field(default_factory=list)

    @property
    def expected_orders(self) -> Dict[str, int]:
        return {
            "scanned": self.n,
            "matched": self.n - 3,
            "mismatched": 1,
            "missing_in_target": 1,
            "known_dlq": 1,
            "extra_in_target": 1,
        }

    @property
    def expected_compat(self) -> Dict[str, int]:
        return {
            "id_type": 1,
            "field_name_empty": 1,
            "field_name_reserved": 1,
            "unsupported_type": 1,
            "nesting_depth": 1,
            "id_size": 0,
            "doc_size": 0,
            "field_name_size": 0,
        }


def _order(i: int, rng: random.Random) -> Dict[str, Any]:
    doc: Dict[str, Any] = {
        "_id": ObjectId.from_datetime(dt.datetime(2026, 1, 1) + dt.timedelta(seconds=i)),
        "order_no": f"ORD-{i:05d}",
        "qty": i % 17,
        "total": round(i * 3.75, 2),
        "big": Int64(10**12 + i),
        "status": rng.choice(["NEW", "PAID", "SHIPPED", "CANCELLED"]),
        "created": dt.datetime(2026, 1, 1) + dt.timedelta(minutes=i, milliseconds=i % 1000),
        "paid": i % 3 == 0,
        "note": None if i % 5 == 0 else f"note {i}",
        "lines": [{"sku": f"SKU-{(i + k) % 50:03d}", "q": k + 1, "price": 9.99 + k} for k in range(i % 4)],
        "customer": {"id": i % 40, "tier": rng.choice(["gold", "silver"]), "address": {"city": rng.choice(["London", "Leeds"]), "zip": f"Z{i % 90}"}},
        "tags": rng.sample(["a", "b", "c", "d"], k=i % 3),
        "synced_at": dt.datetime(2026, 2, 1),
    }
    for name, make in _OPTIONAL_TYPES.items():
        doc[name] = make(i)
    return doc


def _customer(i: int) -> Dict[str, Any]:
    return {
        "_id": f"CUST-{i:04d}",
        "email": f"user{i}@example.com",
        "name": {"first": f"First{i}", "last": f"Last{i}"},
        "since": dt.datetime(2020, 1, 1) + dt.timedelta(days=i),
        "score": i * 1.5,
        "active": i % 2 == 0,
    }


def _reverse(value: Any) -> Any:
    """Same data, every sub-document's field order reversed."""
    if isinstance(value, dict):
        return {k: _reverse(v) for k, v in reversed(list(value.items()))}
    if isinstance(value, list):
        return [_reverse(v) for v in value]
    return value


def _nest(depth: int) -> Dict[str, Any]:
    node: Dict[str, Any] = {"leaf": 1}
    for _ in range(depth):
        node = {"n": node}
    return node


def _probe_types(tgt: Database, prefix: str) -> List[str]:
    dropped = []
    probe = tgt[f"{prefix}_probe"]
    for name, make in _OPTIONAL_TYPES.items():
        try:
            probe.insert_one({"_id": f"probe-{name}", name: make(1)})
        except Exception:  # noqa: BLE001 - target rejects the type
            dropped.append(name)
    _drop(tgt, f"{prefix}_probe")
    return dropped


def _drop(db: Database, name: str) -> None:
    try:
        db.drop_collection(name)
    except Exception:  # noqa: BLE001
        db[name].delete_many({})


def seed(src: Database, tgt: Database, prefix: str = "nosqldvt_demo", n: int = 200,
         dlq_dir: Optional[str] = None, seed_value: int = 42) -> Seeded:
    if n < 10:
        raise ValueError("n must be at least 10")
    rng = random.Random(seed_value)
    s = Seeded(prefix=prefix, n=n, orders=f"{prefix}_orders", customers=f"{prefix}_customers",
               legacy=f"{prefix}_legacy", dlq_path=dlq_dir or os.path.abspath(f"{prefix}_dlq"))
    cleanup(src, tgt, s)
    s.dropped_types = _probe_types(tgt, prefix)
    if s.dropped_types:
        s.notes.append(f"target rejected optional types, left out: {s.dropped_types}")

    # orders ------------------------------------------------------------
    orders = [_order(i, rng) for i in range(n)]
    for d in orders:
        for name in s.dropped_types:
            d.pop(name, None)
    src[s.orders].insert_many([dict(d) for d in orders])

    target_orders = []
    for i, d in enumerate(orders):
        if i in (MISSING_ROW, DLQ_ROW):
            continue
        t = dict(d)
        if i % 2 == 0:
            t["qty"] = Int64(t["qty"])  # same value, wider type: not a difference
        t["synced_at"] = dt.datetime(2026, 3, 1)  # excluded field
        if i == MISMATCH_ROW:
            t["status"] = "CORRUPTED"
        target_orders.append(_reverse(t))
    target_orders.append({"_id": ObjectId.from_datetime(dt.datetime(2030, 1, 1)), "order_no": "ORD-EXTRA", "qty": 1})
    tgt[s.orders].insert_many(target_orders)

    os.makedirs(s.dlq_path, exist_ok=True)
    with open(os.path.join(s.dlq_path, "dlq-0001.json"), "w", encoding="utf-8") as fh:
        record = {"error": "simulated non-retryable error", "payload": {"_id": {"$oid": str(orders[DLQ_ROW]["_id"])}}}
        fh.write(json.dumps(record) + "\n")

    # customers ---------------------------------------------------------
    customers = [_customer(i) for i in range(max(10, n // 4))]
    src[s.customers].insert_many([dict(c) for c in customers])
    tgt[s.customers].insert_many([_reverse(c) for c in customers])
    try:
        src[s.customers].create_index("email", unique=True)
        tgt[s.customers].create_index("email", unique=True)
        s.indexes_created = True
    except Exception as exc:  # noqa: BLE001
        s.notes.append(f"index creation failed: {exc}")

    # legacy (compat, source only) --------------------------------------
    src[s.legacy].insert_many([
        {"_id": 1, "ok": True},
        {"_id": dt.datetime(2026, 1, 1), "bad": "date _id"},
        {"_id": 3, "": "empty field name"},
        {"_id": 4, "__reserved__": "reserved field name"},
        {"_id": 5, "ref": DBRef("other", 1)},
        {"_id": 6, "deep": _nest(25)},
    ])
    return s


def cleanup(src: Database, tgt: Database, s: Seeded) -> None:
    for name in (s.orders, s.customers, s.legacy):
        _drop(src, name)
        _drop(tgt, name)
    dlq_file = os.path.join(s.dlq_path, "dlq-0001.json")
    if os.path.exists(dlq_file):
        os.remove(dlq_file)


def config_dict(s: Seeded, source_uri: str, source_db: str, target_uri: str, target_db: str,
                target_type: str = "firestore", outputs: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    full = ["collection", "aggregate", "document"]
    return {
        "source": {"type": "mongodb", "name": "demo-source", "uri": source_uri, "database": source_db},
        "target": {"type": target_type, "name": "demo-target", "uri": target_uri, "database": target_db},
        "defaults": {
            "exclude_fields": ["synced_at"],
            "document": {"workers": 4, "batch_size": 50},
        },
        "collections": [
            {"name": s.orders, "levels": list(full)},
            {"name": s.customers, "levels": list(full)},
            {"name": s.legacy, "levels": ["compat"]},
        ],
        "dlq": {"path": s.dlq_path},
        "output": outputs or [{"type": "console", "show_passes": False}],
    }

"""Test fixtures.

Tests run against mongomock. mongomock does not implement the aggregation
expression {$type: ...}, which real MongoDB and Firestore support, so a small
shim adds it here (tests only).
"""

from __future__ import annotations

import datetime as dt
import re
import uuid

import pytest
from bson import Binary, Code, DBRef, Decimal128, Int64, MaxKey, MinKey, ObjectId, Regex, Timestamp

mongomock = pytest.importorskip("mongomock")
from mongomock import aggregate as _mm_agg  # noqa: E402

from nosqldvt.config import load_config_dict  # noqa: E402


def _bson_type_name(value) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, Int64):
        return "long"
    if isinstance(value, int):
        return "int" if -(2**31) <= value < 2**31 else "long"
    if isinstance(value, float):
        return "double"
    if isinstance(value, Decimal128):
        return "decimal"
    if isinstance(value, str):
        return "string"
    if isinstance(value, ObjectId):
        return "objectId"
    if isinstance(value, dt.datetime):
        return "date"
    if value is None:
        return "null"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, (list, tuple)):
        return "array"
    if isinstance(value, (Binary, bytes, uuid.UUID)):
        return "binData"
    if isinstance(value, (Regex, re.Pattern)):
        return "regex"
    if isinstance(value, Timestamp):
        return "timestamp"
    if isinstance(value, DBRef):
        return "dbPointer"
    if isinstance(value, Code):
        return "javascript"
    if isinstance(value, MinKey):
        return "minKey"
    if isinstance(value, MaxKey):
        return "maxKey"
    return "unknown"


_orig_parse = _mm_agg._Parser.parse


def _parse_with_type(self, expression):
    if isinstance(expression, dict) and len(expression) == 1 and "$type" in expression:
        arg = expression["$type"]
        if isinstance(arg, list):
            arg = arg[0]
        try:
            value = _orig_parse(self, arg)
        except KeyError:
            return "missing"
        return _bson_type_name(value)
    return _orig_parse(self, expression)


_mm_agg._Parser.parse = _parse_with_type


def mock_factory():
    """Connector factory backed by one mongomock client per endpoint name."""
    from nosqldvt.connectors import REGISTRY

    clients = {}

    def factory(endpoint):
        if endpoint.name not in clients:
            clients[endpoint.name] = mongomock.MongoClient(f"mongodb://{endpoint.name}")
        connector = REGISTRY[endpoint.type](endpoint, client=clients[endpoint.name])
        connector.close = lambda: None  # keep the in-memory data between runs
        return connector

    return factory


@pytest.fixture
def env():
    """Returns (config_builder, source_db, target_db, factory)."""
    factory = mock_factory()
    base = {
        "source": {"name": "src", "uri": "mongodb://src", "database": "shop"},
        "target": {"name": "tgt", "uri": "mongodb://tgt"},
        "defaults": {"document": {"workers": 2, "batch_size": 3}},
    }

    def build(**overrides):
        raw = dict(base)
        raw.update(overrides)
        return load_config_dict(raw)

    cfg = build()
    src_db = factory(cfg.source).db
    tgt_db = factory(cfg.target).db
    return build, src_db, tgt_db, factory

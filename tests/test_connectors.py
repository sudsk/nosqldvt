"""The validators must work with any Connector, including one with only the required methods."""

from typing import Any, Dict, Iterator, List, Optional, Sequence

import pytest

from nosqldvt import runner
from nosqldvt.config import ConfigError, Endpoint, load_config_dict
from nosqldvt.connectors import create
from nosqldvt.connectors.base import Connector
from nosqldvt.results import FAIL, INFO, PASS

DATA: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}


class DictConnector(Connector):
    """Minimal table store with a composite primary key (pk, ck), like Cassandra or Spanner."""

    kind = "dict"
    key_label = "PRIMARY KEY"

    def __init__(self, endpoint: Endpoint):
        super().__init__(endpoint)
        self.tables = DATA.setdefault(endpoint.name, {})

    def list_collections(self) -> List[str]:
        return sorted(self.tables)

    def count(self, collection, filter=None) -> int:
        return len(self.tables.get(collection, []))

    def scan(self, collection, filter, batch_size) -> Iterator[Dict[str, Any]]:
        return iter(self.tables.get(collection, []))

    def sample(self, collection, filter, size, batch_size):
        return iter(self.tables.get(collection, [])[:size])

    def fetch(self, collection, keys: Sequence[Any]):
        wanted = set(keys)
        return (r for r in self.tables.get(collection, []) if self.key(r) in wanted)

    def scan_keys(self, collection, filter, batch_size):
        return (self.key(r) for r in self.tables.get(collection, []))

    def key(self, record) -> Any:
        return (record["pk"], record["ck"])


@pytest.fixture
def dict_env(monkeypatch):
    DATA.clear()
    raw = {
        "source": {"type": "dict", "name": "src", "uri": "mem://src", "database": "ks"},
        "target": {"type": "dict", "name": "tgt", "uri": "mem://tgt"},
        "collections": ["events"],
        "defaults": {"levels": ["compat", "collection", "aggregate", "document"], "document": {"workers": 1, "batch_size": 2}},
    }
    return load_config_dict(raw), lambda ep: DictConnector(ep)


def test_generic_connector_runs_all_levels(dict_env):
    cfg, factory = dict_env
    rows = [{"pk": "a", "ck": i, "v": i * 10} for i in range(5)]
    DATA["src"] = {"events": [dict(r) for r in rows]}
    tgt_rows = [dict(r) for r in rows]
    tgt_rows[2]["v"] = 999
    DATA["tgt"] = {"events": tgt_rows}

    summary = runner.run(cfg, connector_factory=factory)
    by = {(r.validation_type, r.check): r for r in summary.results}
    assert by[("collection", "count")].status == PASS
    assert by[("collection", "indexes")].status == INFO  # optional capability -> skipped
    assert by[("aggregate", "field_stats")].status == INFO
    assert by[("compat", "rules")].status == INFO  # no rules for target type "dict"
    doc = by[("document", "documents")]
    assert doc.status == FAIL and doc.detail["mismatched"] == 1
    mismatch = by[("document", "mismatch")]
    assert mismatch.field == "PRIMARY KEY" and mismatch.difference == "v"
    assert mismatch.source_value == '["a", 2]'


def test_unknown_and_planned_connector_types():
    with pytest.raises(ConfigError, match="planned"):
        create(Endpoint(name="x", uri="u", type="cassandra", database="d"))
    with pytest.raises(ConfigError, match="unknown connector type"):
        create(Endpoint(name="x", uri="u", type="nope", database="d"))


def test_default_types():
    cfg = load_config_dict({"source": {"uri": "a", "database": "x"}, "target": {"uri": "b"}})
    assert (cfg.source.type, cfg.target.type) == ("mongodb", "firestore")

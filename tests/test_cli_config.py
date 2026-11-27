import json

import pytest
import yaml

from nosqldvt.cli import main
from nosqldvt.config import ConfigError, EXAMPLE_CONFIG, load_config_dict
from nosqldvt.results import Result, RunSummary
from nosqldvt.writers import CsvWriter, JsonlWriter
import datetime as dt


def test_example_config_parses(monkeypatch):
    monkeypatch.setenv("SOURCE_MONGO_URI", "mongodb://a")
    monkeypatch.setenv("FIRESTORE_MONGO_URI", "mongodb://b")
    cfg = load_config_dict(yaml.safe_load(EXAMPLE_CONFIG))
    specs = cfg.resolve_collections(["orders", "customers", "other"])
    assert [s.name for s in specs] == ["orders", "customers"]
    orders = specs[0]
    assert orders.settings["document"]["sample_rate"] == 0.1
    assert orders.settings["document"]["batch_size"] == 500  # inherited
    assert orders.filter == {"status": {"$ne": "draft"}}


def test_env_var_required():
    with pytest.raises(ConfigError):
        load_config_dict({"source": {"uri": "${DOCVAL_NOPE}", "database": "x"}, "target": {"uri": "y"}})


def test_env_default():
    cfg = load_config_dict({"source": {"uri": "${DOCVAL_NOPE:-mongodb://h}", "database": "x"}, "target": {"uri": "y"}})
    assert cfg.source.uri == "mongodb://h"
    assert cfg.target.database == "x"


def test_extended_json_filter():
    cfg = load_config_dict({
        "source": {"uri": "a", "database": "x"}, "target": {"uri": "b"},
        "collections": [{"name": "c", "filter": '{"_id": {"$gte": {"$oid": "65f000000000000000000000"}}}'}],
    })
    spec = cfg.resolve_collections(["c"])[0]
    from bson import ObjectId
    assert spec.filter["_id"]["$gte"] == ObjectId("65f000000000000000000000")


def test_bad_level_rejected():
    with pytest.raises(ConfigError):
        load_config_dict({"source": {"uri": "a", "database": "x"}, "target": {"uri": "b"}, "defaults": {"levels": ["rows"]}})


def test_cli_init_and_check(tmp_path, monkeypatch, capsys):
    path = tmp_path / "nosqldvt.yaml"
    assert main(["init", "-o", str(path)]) == 0
    monkeypatch.setenv("SOURCE_MONGO_URI", "mongodb://a")
    monkeypatch.setenv("FIRESTORE_MONGO_URI", "mongodb://b")
    assert main(["check-config", "-c", str(path)]) == 0
    assert "orders" in capsys.readouterr().out


def test_file_writers(tmp_path):
    s = RunSummary("r1", dt.datetime.now(dt.timezone.utc), [Result("c", "collection", "count", "pass", source_value="1", target_value="1", detail={"x": 1})])
    JsonlWriter(str(tmp_path / "r.jsonl")).write(s)
    CsvWriter(str(tmp_path / "r.csv")).write(s)
    row = json.loads((tmp_path / "r.jsonl").read_text().splitlines()[0])
    assert row["check"] == "count" and json.loads(row["detail"]) == {"x": 1}
    assert (tmp_path / "r.csv").read_text().startswith("run_id,")

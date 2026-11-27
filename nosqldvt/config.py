"""YAML configuration loading.

Config values support ${ENV_VAR} and ${ENV_VAR:-default} expansion so that
connection strings and credentials never need to live in the file.
Query filters are parsed as MongoDB Extended JSON, so {"$oid": "..."} and
{"$date": "..."} work as expected.
"""

from __future__ import annotations

import copy
import json
import os
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import yaml
from bson import json_util

VALID_LEVELS = ("compat", "collection", "aggregate", "document")
_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


class ConfigError(ValueError):
    pass


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        def repl(m: "re.Match[str]") -> str:
            name, default = m.group(1), m.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise ConfigError(f"Environment variable {name} is not set")

        return _ENV_RE.sub(repl, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    out = copy.deepcopy(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def parse_filter(raw: Any) -> Dict[str, Any]:
    """Parse a query filter given as a YAML mapping or an Extended JSON string."""
    if raw in (None, "", {}):
        return {}
    if isinstance(raw, str):
        parsed = json_util.loads(raw)
    else:
        parsed = json_util.loads(json.dumps(raw))
    if not isinstance(parsed, dict):
        raise ConfigError(f"filter must be a mapping, got {type(parsed).__name__}")
    return parsed


DEFAULT_SETTINGS: Dict[str, Any] = {
    "levels": ["collection", "aggregate", "document"],
    "exclude_fields": [],
    "numeric_mode": "value",  # "value": 1 == 1.0 == NumberLong(1); "strict": BSON types must match
    "float_tolerance": 1e-9,
    "collection": {
        "compare_indexes": True,
    },
    "aggregate": {
        "fields": "auto",  # "auto" or a list of (dotted) field paths
        "discover_sample_size": 1000,
        "max_depth": 2,
        "type_distribution": True,
    },
    "document": {
        "batch_size": 500,
        "workers": 4,
        "sample_rate": None,  # e.g. 0.1 to check a random 10% of source documents
        "sample_size": None,  # or an absolute number of documents
        "check_extra_in_target": True,
        "max_mismatch_details": 100,
        "max_field_diffs": 10,
    },
    "compat": {
        "sample_rate": None,
        "max_violation_details": 100,
    },
}


@dataclass
class Endpoint:
    name: str
    uri: str
    type: str = "mongodb"
    database: Optional[str] = None
    options: Dict[str, Any] = field(default_factory=dict)


@dataclass
class CollectionSpec:
    name: str
    target_name: str
    filter: Dict[str, Any]
    settings: Dict[str, Any]

    @property
    def levels(self) -> List[str]:
        return list(self.settings["levels"])


@dataclass
class Config:
    source: Endpoint
    target: Endpoint
    collections: List[Dict[str, Any]]  # raw specs; may include "*"
    defaults: Dict[str, Any]
    outputs: List[Dict[str, Any]]
    dlq: Optional[Dict[str, Any]] = None

    def resolve_collections(self, source_collection_names: List[str]) -> List[CollectionSpec]:
        """Expand "*" into all source collections and merge per-collection settings."""
        specs: Dict[str, CollectionSpec] = {}
        for raw in self.collections:
            if isinstance(raw, str):
                raw = {"name": raw}
            name = raw.get("name")
            if not name:
                raise ConfigError("every collection entry needs a name")
            overrides = {k: v for k, v in raw.items() if k not in ("name", "target_name", "filter")}
            settings = _deep_merge(self.defaults, overrides)
            _validate_settings(settings, name)
            names = sorted(n for n in source_collection_names if not n.startswith("system.")) if name == "*" else [name]
            for n in names:
                if name == "*" and n in specs:
                    continue  # explicit entries win over the wildcard
                specs[n] = CollectionSpec(
                    name=n,
                    target_name=raw.get("target_name", n) if name != "*" else n,
                    filter=parse_filter(raw.get("filter")),
                    settings=settings,
                )
        return list(specs.values())


def _validate_settings(settings: Dict[str, Any], where: str) -> None:
    bad = [lvl for lvl in settings["levels"] if lvl not in VALID_LEVELS]
    if bad:
        raise ConfigError(f"{where}: unknown level(s) {bad}; valid levels are {list(VALID_LEVELS)}")
    if settings["numeric_mode"] not in ("value", "strict"):
        raise ConfigError(f"{where}: numeric_mode must be 'value' or 'strict'")
    doc = settings["document"]
    if doc.get("sample_rate") is not None and not 0 < float(doc["sample_rate"]) <= 1:
        raise ConfigError(f"{where}: document.sample_rate must be in (0, 1]")
    if int(doc["batch_size"]) < 1 or int(doc["workers"]) < 1:
        raise ConfigError(f"{where}: document.batch_size and document.workers must be >= 1")


def _endpoint(raw: Dict[str, Any], role: str, default_type: str, fallback_db: Optional[str] = None) -> Endpoint:
    if not raw or "uri" not in raw:
        raise ConfigError(f"{role}.uri is required")
    return Endpoint(
        name=raw.get("name", role),
        uri=raw["uri"],
        type=str(raw.get("type", default_type)).lower(),
        database=raw.get("database", fallback_db),
        options=raw.get("options", {}) or {},
    )


def load_config_dict(raw: Dict[str, Any]) -> Config:
    raw = _expand_env(raw or {})
    source = _endpoint(raw.get("source", {}), "source", "mongodb")
    target = _endpoint(raw.get("target", {}), "target", "firestore", fallback_db=source.database)
    if not source.database:
        raise ConfigError("source.database is required")
    collections = raw.get("collections") or ["*"]
    defaults = _deep_merge(DEFAULT_SETTINGS, raw.get("defaults", {}) or {})
    _validate_settings(defaults, "defaults")
    outputs = raw.get("output") or [{"type": "console"}]
    return Config(
        source=source,
        target=target,
        collections=collections,
        defaults=defaults,
        outputs=outputs,
        dlq=raw.get("dlq"),
    )


def load_config(path: str) -> Config:
    with open(path, "r", encoding="utf-8") as fh:
        return load_config_dict(yaml.safe_load(fh))


EXAMPLE_CONFIG = """\
# nosqldvt configuration
# Connector types: source mongodb -> target firestore (Firestore with MongoDB compatibility)
# Values support ${ENV_VAR} and ${ENV_VAR:-default} expansion.

source:
  type: mongodb
  name: mongo-prod
  uri: ${SOURCE_MONGO_URI}
  database: shop

target:
  type: firestore
  name: firestore
  # Firestore with MongoDB compatibility connection string, e.g.
  # mongodb://USER:PASS@UID.LOCATION.firestore.goog:443/DATABASE?loadBalanced=true&tls=true&authMechanism=SCRAM-SHA-256&retryWrites=false
  uri: ${FIRESTORE_MONGO_URI}
  database: shop          # defaults to source.database

defaults:
  levels: [collection, aggregate, document]   # also available: compat (source-side pre-migration scan)
  exclude_fields: []                          # dotted paths ignored everywhere, e.g. [audit.updated_at]
  numeric_mode: value                         # value | strict
  float_tolerance: 1.0e-9
  document:
    batch_size: 500
    workers: 4
    sample_rate: null                         # e.g. 0.1 for a random 10% sample
    check_extra_in_target: true
    max_mismatch_details: 100

collections:
  - name: orders
    filter: {status: {$ne: "draft"}}         # Extended JSON: {"_id": {"$gte": {"$oid": "..."}}}
    exclude_fields: [last_seen]
    document:
      sample_rate: 0.1
  - name: customers
  # - name: "*"                               # every collection in the source database

# Optional: ids written to the migration Dataflow dead-letter queue are
# reported as known_dlq rather than unexplained missing documents.
# dlq:
#   path: gs://my-migration-bucket/dlq/      # or a local directory
#   id_field: auto                           # or a dotted path inside each record

output:
  - type: console
  - type: jsonl
    path: results.jsonl
  # - type: csv
  #   path: results.csv
  # - type: bigquery
  #   table: my-project.nosqldvt.results
"""

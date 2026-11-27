"""Connector interface.

A connector wraps one database (source or target) behind the operations the
validators need. Records are plain Python mappings; values are compared via
nosqldvt.normalize.canonical, so connectors should return native Python / BSON
values (int, float, Decimal, str, bytes, datetime, dict, list, ...).

To add a new source or GCP target (e.g. Cassandra -> Spanner), implement this
class and register it in nosqldvt.connectors.REGISTRY.

Optional capabilities raise NotSupported; the affected checks are then
reported as skipped instead of failing the run.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Set, Tuple

from ..config import Endpoint

Record = Mapping[str, Any]


class NotSupported(Exception):
    """Raised by a connector for an optional capability it does not implement."""


class Connector(ABC):
    #: connector type name as used in config (e.g. "mongodb", "firestore")
    kind: str = ""
    #: label of the primary key in reports (e.g. "_id", "PRIMARY KEY")
    key_label: str = "key"

    def __init__(self, endpoint: Endpoint):
        self.endpoint = endpoint

    # ---- catalogue -------------------------------------------------------
    @abstractmethod
    def list_collections(self) -> List[str]:
        """Collections / tables in the configured database or keyspace."""

    def collection_exists(self, collection: str) -> bool:
        return collection in set(self.list_collections())

    # ---- reads -----------------------------------------------------------
    @abstractmethod
    def count(self, collection: str, filter: Optional[Dict[str, Any]] = None) -> int:
        ...

    @abstractmethod
    def scan(self, collection: str, filter: Optional[Dict[str, Any]], batch_size: int) -> Iterator[Record]:
        """Stream every record matching the filter (any order)."""

    @abstractmethod
    def sample(self, collection: str, filter: Optional[Dict[str, Any]], size: int, batch_size: int) -> Iterator[Record]:
        """Stream a random sample of about `size` records."""

    @abstractmethod
    def fetch(self, collection: str, keys: Sequence[Any]) -> Iterator[Record]:
        """Records whose primary key is in `keys` (missing keys are simply absent)."""

    @abstractmethod
    def scan_keys(self, collection: str, filter: Optional[Dict[str, Any]], batch_size: int) -> Iterator[Any]:
        """Stream only the primary keys of matching records."""

    @abstractmethod
    def key(self, record: Record) -> Any:
        """Primary key of a record (a scalar, or a tuple for composite keys)."""

    # ---- optional capabilities ------------------------------------------
    def indexes(self, collection: str) -> Dict[Tuple, Dict[str, Any]]:
        """Secondary indexes keyed by ((field, direction), ...) -> options incl. 'name'."""
        raise NotSupported("indexes")

    def field_stats(
        self, collection: str, filter: Optional[Dict[str, Any]], fields: List[str], containers: Set[str]
    ) -> Dict[str, Dict[str, Any]]:
        """Server-side per-field stats: {path: {exists, nulls, min?, max?, sum?}}.

        min/max/sum are only expected for paths not in `containers`.
        """
        raise NotSupported("field_stats")

    def type_distribution(self, collection: str, filter: Optional[Dict[str, Any]], field: str) -> Dict[str, int]:
        """Count of records per value type for a field path (type names are connector-specific)."""
        raise NotSupported("type_distribution")

    def discover_fields(
        self, collection: str, filter: Optional[Dict[str, Any]], sample_size: int, max_depth: int
    ) -> Tuple[List[str], Set[str]]:
        """Field paths seen in a sample, plus the subset holding objects/arrays."""
        paths: Set[str] = set()
        containers: Set[str] = set()
        for rec in self.sample(collection, filter, sample_size, batch_size=min(sample_size, 1000)):
            _collect_paths(rec, "", 1, max_depth, paths, containers)
        return sorted(paths), containers

    def close(self) -> None:
        pass


def _collect_paths(doc: Mapping[str, Any], prefix: str, depth: int, max_depth: int, out: Set[str], containers: Set[str]) -> None:
    for key, value in doc.items():
        key = str(key)
        if not key or "$" in key or "." in key:
            continue  # cannot be addressed as a dotted path
        path = f"{prefix}.{key}" if prefix else key
        out.add(path)
        if isinstance(value, (Mapping, list)):
            containers.add(path)
        if isinstance(value, Mapping) and depth < max_depth:
            _collect_paths(value, path, depth + 1, max_depth, out, containers)

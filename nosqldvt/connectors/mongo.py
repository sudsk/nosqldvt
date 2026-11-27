"""MongoDB wire-protocol connector.

Used for MongoDB sources (self-managed, Atlas, and Mongo-API services such as
DocumentDB or Cosmos DB) and for the Firestore with MongoDB compatibility
target. The `firestore` kind differs only in its type name, which selects the
Firestore compatibility rules for the compat level.
"""

from __future__ import annotations

from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, Tuple

from pymongo import MongoClient

from ..config import Endpoint
from .base import Connector, Record

_INDEX_OPTIONS = ("unique", "sparse", "partialFilterExpression", "expireAfterSeconds", "collation")


def _client(endpoint: Endpoint) -> MongoClient:
    options: Dict[str, Any] = {
        "appname": "nosqldvt",
        "serverSelectionTimeoutMS": 30000,
        # read-only tool; Firestore does not support retryable writes
        "retryWrites": False,
    }
    options.update(endpoint.options)
    return MongoClient(endpoint.uri, **options)


class MongoConnector(Connector):
    kind = "mongodb"
    key_label = "_id"

    def __init__(self, endpoint: Endpoint, client: Optional[MongoClient] = None):
        super().__init__(endpoint)
        self.client = client if client is not None else _client(endpoint)
        self.db = self.client[endpoint.database]

    # ---- catalogue -------------------------------------------------------
    def list_collections(self) -> List[str]:
        return [n for n in self.db.list_collection_names() if not n.startswith("system.")]

    # ---- reads -----------------------------------------------------------
    def count(self, collection: str, filter: Optional[Dict[str, Any]] = None) -> int:
        return self.db[collection].count_documents(filter or {})

    def scan(self, collection: str, filter: Optional[Dict[str, Any]], batch_size: int) -> Iterator[Record]:
        return iter(self.db[collection].find(filter or {}, batch_size=batch_size))

    def sample(self, collection: str, filter: Optional[Dict[str, Any]], size: int, batch_size: int) -> Iterator[Record]:
        pipeline: List[Dict[str, Any]] = [{"$match": filter}] if filter else []
        pipeline.append({"$sample": {"size": int(size)}})
        return iter(self.db[collection].aggregate(pipeline, allowDiskUse=True, batchSize=batch_size))

    def fetch(self, collection: str, keys: Sequence[Any]) -> Iterator[Record]:
        return iter(self.db[collection].find({"_id": {"$in": list(keys)}}))

    def scan_keys(self, collection: str, filter: Optional[Dict[str, Any]], batch_size: int) -> Iterator[Any]:
        for d in self.db[collection].find(filter or {}, {"_id": 1}, batch_size=batch_size):
            yield d["_id"]

    def key(self, record: Record) -> Any:
        return record["_id"]

    # ---- optional capabilities ------------------------------------------
    def indexes(self, collection: str) -> Dict[Tuple, Dict[str, Any]]:
        out: Dict[Tuple, Dict[str, Any]] = {}
        for idx in self.db[collection].list_indexes():
            if idx.get("name") == "_id_":
                continue
            key = tuple((k, int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v) for k, v in idx["key"].items())
            out[key] = {"name": idx.get("name"), **{o: idx[o] for o in _INDEX_OPTIONS if o in idx}}
        return out

    def field_stats(self, collection: str, filter: Optional[Dict[str, Any]], fields: List[str], containers: Set[str]) -> Dict[str, Dict[str, Any]]:
        group: Dict[str, Any] = {"_id": None}
        for j, path in enumerate(fields):
            ref = f"${path}"
            group[f"f{j}_exists"] = {"$sum": {"$cond": [{"$eq": [{"$type": ref}, "missing"]}, 0, 1]}}
            group[f"f{j}_nulls"] = {"$sum": {"$cond": [{"$eq": [{"$type": ref}, "null"]}, 1, 0]}}
            if path in containers:
                continue
            group[f"f{j}_min"] = {"$min": ref}
            group[f"f{j}_max"] = {"$max": ref}
            group[f"f{j}_sum"] = {"$sum": ref}
        pipeline: List[Dict[str, Any]] = [{"$match": filter}] if filter else []
        pipeline.append({"$group": group})
        row: Dict[str, Any] = next(iter(self.db[collection].aggregate(pipeline, allowDiskUse=True)), {})
        out: Dict[str, Dict[str, Any]] = {}
        for j, path in enumerate(fields):
            metrics = ("exists", "nulls") if path in containers else ("exists", "nulls", "min", "max", "sum")
            out[path] = {m: row.get(f"f{j}_{m}") for m in metrics}
        return out

    def type_distribution(self, collection: str, filter: Optional[Dict[str, Any]], field: str) -> Dict[str, int]:
        pipeline: List[Dict[str, Any]] = [{"$match": filter}] if filter else []
        pipeline.append({"$group": {"_id": {"$type": f"${field}"}, "n": {"$sum": 1}}})
        return {row["_id"]: int(row["n"]) for row in self.db[collection].aggregate(pipeline, allowDiskUse=True)}

    def close(self) -> None:
        self.client.close()


class FirestoreMongoConnector(MongoConnector):
    """Firestore with MongoDB compatibility (Google Cloud)."""

    kind = "firestore"


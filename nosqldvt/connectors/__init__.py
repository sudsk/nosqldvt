"""Connector registry.

Supported today:
  source  mongodb    MongoDB (self-managed / Atlas) and Mongo-API services
  target  firestore  Firestore with MongoDB compatibility

Planned (NoSQL -> GCP pairs not covered by Google's DVT):
  cassandra   -> spanner   (Spanner Cassandra endpoint / adapter)
  cockroachdb -> spanner   (PostgreSQL dialect)
  dynamodb    -> bigtable | spanner | firestore
"""

from __future__ import annotations

from typing import Callable, Dict, Type

from ..config import ConfigError, Endpoint
from .base import Connector, NotSupported, Record
from .mongo import FirestoreMongoConnector, MongoConnector

REGISTRY: Dict[str, Type[Connector]] = {
    "mongodb": MongoConnector,
    "firestore": FirestoreMongoConnector,
}

PLANNED = ("cassandra", "cockroachdb", "dynamodb", "spanner", "bigtable")

ConnectorFactory = Callable[[Endpoint], Connector]


def create(endpoint: Endpoint) -> Connector:
    kind = endpoint.type
    if kind not in REGISTRY:
        hint = " (planned, not implemented yet)" if kind in PLANNED else ""
        raise ConfigError(f"unknown connector type {kind!r}{hint}; available: {sorted(REGISTRY)}")
    return REGISTRY[kind](endpoint)


__all__ = ["Connector", "ConnectorFactory", "NotSupported", "Record", "REGISTRY", "create"]

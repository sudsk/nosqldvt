"""MongoDB-wire connections for source and target."""

from __future__ import annotations

from typing import Callable, Dict

from pymongo import MongoClient

from .config import Endpoint

ClientFactory = Callable[[Endpoint], MongoClient]


def default_client_factory(endpoint: Endpoint) -> MongoClient:
    options: Dict = {
        "appname": "docval",
        "serverSelectionTimeoutMS": 30000,
        # docval only reads; disable retryable writes, which Firestore does not support.
        "retryWrites": False,
    }
    options.update(endpoint.options)
    return MongoClient(endpoint.uri, **options)

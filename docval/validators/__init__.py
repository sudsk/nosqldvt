"""Validation levels.

Each validator exposes run(ctx) -> list[Result]. Levels mirror Google's DVT:

  collection  ~ DVT table-level   : document counts, index definitions
  aggregate   ~ DVT column-level  : per-field exists/null/min/max/sum and BSON type mix
  document    ~ DVT row-level     : per-document canonical hash comparison by _id
  compat      (no DVT equivalent) : source-side scan for Firestore-incompatible data
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Set

from pymongo.collection import Collection

from ..config import CollectionSpec


@dataclass
class Context:
    source: Collection
    target: Collection
    spec: CollectionSpec
    dlq_ids: Optional[Set[str]] = None
    cache: Dict[str, Any] = field(default_factory=dict)

    @property
    def settings(self) -> Dict[str, Any]:
        return self.spec.settings

    @property
    def numeric_mode(self) -> str:
        return self.settings["numeric_mode"]

    @property
    def exclude_fields(self):
        return self.settings.get("exclude_fields") or []

    @property
    def filter(self) -> Dict[str, Any]:
        return self.spec.filter

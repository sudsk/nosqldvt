"""Validation levels.

Each validator exposes run(ctx) -> list[Result] and talks to the databases only
through the Connector interface, so it works for any source/target pair.
Levels mirror Google's DVT:

  collection  ~ DVT table-level   : record counts, index definitions
  aggregate   ~ DVT column-level  : per-field exists/null/min/max/sum and type mix
  document    ~ DVT row-level     : per-record canonical hash comparison by primary key
  compat      (no DVT equivalent) : source-side scan against the target's limits
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Set

from ..config import CollectionSpec
from ..connectors.base import Connector


@dataclass
class Context:
    source: Connector
    target: Connector
    spec: CollectionSpec
    dlq_ids: Optional[Set[str]] = None
    cache: Dict[str, Any] = field(default_factory=dict)

    @property
    def src_coll(self) -> str:
        return self.spec.name

    @property
    def tgt_coll(self) -> str:
        return self.spec.target_name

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

"""Target compatibility rules, keyed by target connector type.

Each rules module exposes:
  CHECKS                     tuple of check names (reported even when zero)
  violations(record, cfg)    yields (check, where) for every broken rule
"""

from __future__ import annotations

from types import ModuleType
from typing import Dict

from . import firestore

RULES: Dict[str, ModuleType] = {
    "firestore": firestore,
}

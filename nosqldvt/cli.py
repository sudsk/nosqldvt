"""nosqldvt command line interface."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from typing import List, Optional

from . import __version__
from .config import EXAMPLE_CONFIG, VALID_LEVELS, ConfigError, load_config
from .writers import build_writers


def _csv(value: Optional[str]) -> Optional[List[str]]:
    return [v.strip() for v in value.split(",") if v.strip()] if value else None


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="nosqldvt", description="Validate NoSQL -> Google Cloud database migrations (DVT-style).")
    parser.add_argument("--version", action="version", version=f"nosqldvt {__version__}")
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="run validations")
    p_run.add_argument("-c", "--config", required=True, help="YAML config file")
    p_run.add_argument("--collections", help="comma-separated subset of collections")
    p_run.add_argument("--levels", help=f"comma-separated subset of levels: {','.join(VALID_LEVELS)}")
    p_run.add_argument("--run-id", help="run identifier (default: random)")
    p_run.add_argument("--fail-on-warn", action="store_true", help="exit non-zero on warnings too")

    p_init = sub.add_parser("init", help="print an example config")
    p_init.add_argument("-o", "--output", help="write to file instead of stdout")

    p_check = sub.add_parser("check-config", help="validate a config file and list resolved settings")
    p_check.add_argument("-c", "--config", required=True)

    p_demo = sub.add_parser("demo", help="seed or clean up demo data with known differences (see nosqldvt.demo)")
    p_demo.add_argument("action", choices=["seed", "cleanup"])
    p_demo.add_argument("--source-uri", default=os.environ.get("NOSQLDVT_SOURCE_URI"),
                        help="MongoDB source URI (default: $NOSQLDVT_SOURCE_URI)")
    p_demo.add_argument("--target-uri", default=os.environ.get("NOSQLDVT_TARGET_URI"),
                        help="target URI, e.g. Firestore with MongoDB compatibility (default: $NOSQLDVT_TARGET_URI)")
    p_demo.add_argument("--source-db", help="source database (default: from URI, else nosqldvt_demo)")
    p_demo.add_argument("--target-db", help="target database (default: from URI, else the source database)")
    p_demo.add_argument("--target-type", default="firestore")
    p_demo.add_argument("--prefix", default="nosqldvt_demo", help="collection name prefix")
    p_demo.add_argument("-n", type=int, default=200, help="number of orders")
    p_demo.add_argument("--config", help="also write a run config here (URIs as ${NOSQLDVT_SOURCE_URI}/${NOSQLDVT_TARGET_URI})")

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    logging.getLogger("pymongo").setLevel(logging.WARNING)

    if args.command == "demo":
        return _demo(args)

    if args.command == "init":
        if args.output:
            with open(args.output, "w", encoding="utf-8") as fh:
                fh.write(EXAMPLE_CONFIG)
        else:
            sys.stdout.write(EXAMPLE_CONFIG)
        return 0

    try:
        config = load_config(args.config)
    except (ConfigError, OSError) as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    if args.command == "check-config":
        print(f"source: {config.source.name} db={config.source.database}")
        print(f"target: {config.target.name} db={config.target.database}")
        print(f"collections: {[c if isinstance(c, str) else c.get('name') for c in config.collections]}")
        print(f"outputs: {[o.get('type') for o in config.outputs]}")
        return 0

    from .runner import run  # imported late so `init` works without a server

    levels = _csv(args.levels)
    if levels and any(lvl not in VALID_LEVELS for lvl in levels):
        print(f"unknown level in {levels}; valid: {list(VALID_LEVELS)}", file=sys.stderr)
        return 2
    try:
        writers = build_writers(config.outputs)
    except (KeyError, ValueError) as exc:
        print(f"config error in output: {exc}", file=sys.stderr)
        return 2

    summary = run(config, only_collections=_csv(args.collections), only_levels=levels, run_id=args.run_id)
    for w in writers:
        w.write(summary)

    if not summary.ok:
        return 1
    if args.fail_on_warn and summary.counts().get("warn"):
        return 1
    return 0


def _db_names(args) -> tuple:
    from pymongo.uri_parser import parse_uri

    def from_uri(uri: str) -> Optional[str]:
        try:
            return parse_uri(uri).get("database")
        except Exception:  # noqa: BLE001
            return None

    source_db = args.source_db or from_uri(args.source_uri) or "nosqldvt_demo"
    target_db = args.target_db or from_uri(args.target_uri) or source_db
    return source_db, target_db


def _demo(args) -> int:
    import yaml
    from pymongo import MongoClient

    from . import demo

    if not args.source_uri or not args.target_uri:
        print("demo needs --source-uri/--target-uri or NOSQLDVT_SOURCE_URI/NOSQLDVT_TARGET_URI", file=sys.stderr)
        return 2
    source_db, target_db = _db_names(args)
    src = MongoClient(args.source_uri, appname="nosqldvt-demo")[source_db]
    tgt = MongoClient(args.target_uri, appname="nosqldvt-demo", retryWrites=False)[target_db]
    seeded = demo.Seeded(prefix=args.prefix, n=args.n, orders=f"{args.prefix}_orders",
                         customers=f"{args.prefix}_customers", legacy=f"{args.prefix}_legacy",
                         dlq_path=os.path.abspath(f"{args.prefix}_dlq"))
    if args.action == "cleanup":
        demo.cleanup(src, tgt, seeded)
        print(f"removed {args.prefix}_* collections from {source_db} and {target_db}")
        return 0

    seeded = demo.seed(src, tgt, prefix=args.prefix, n=args.n)
    print(f"seeded {seeded.orders}, {seeded.customers}, {seeded.legacy} (source db {source_db}, target db {target_db})")
    for note in seeded.notes:
        print(f"note: {note}")
    print(f"expected for {seeded.orders}: {seeded.expected_orders}")
    if args.config:
        cfg = demo.config_dict(seeded, "${NOSQLDVT_SOURCE_URI}", source_db, "${NOSQLDVT_TARGET_URI}", target_db,
                               args.target_type)
        with open(args.config, "w", encoding="utf-8") as fh:
            yaml.safe_dump(cfg, fh, sort_keys=False)
        print(f"wrote {args.config}; run: nosqldvt run -c {args.config}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

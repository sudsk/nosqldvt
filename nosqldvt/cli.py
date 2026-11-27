"""nosqldvt command line interface."""

from __future__ import annotations

import argparse
import logging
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

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    logging.getLogger("pymongo").setLevel(logging.WARNING)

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


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

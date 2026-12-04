#!/usr/bin/env python3
"""Delete exactly one benchmark run's rows.

This is destructive by design and therefore requires ``--yes``. Use
``--dry-run`` to see what would be removed without touching anything.
"""

from __future__ import annotations

import argparse
import sys

from flowbench.db import DatabaseEnvError, reset_run
from flowbench.db.reset import ResetError, summarise


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Reset one FlowBench run.")
    parser.add_argument("--run-id", required=True, help="the run to remove")
    parser.add_argument("--dsn", help="controller connection string (defaults to env)")
    parser.add_argument("--dry-run", action="store_true", help="count rows, delete nothing")
    parser.add_argument(
        "--yes",
        action="store_true",
        help="required to actually delete; there is no undo",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if not args.dry_run and not args.yes:
        print(
            "refusing to delete without --yes; run with --dry-run to inspect first",
            file=sys.stderr,
        )
        return 2

    try:
        counts = reset_run(args.run_id, dsn=args.dsn, dry_run=args.dry_run)
    except (ResetError, DatabaseEnvError) as exc:
        print(f"reset error: {exc}", file=sys.stderr)
        return 1

    prefix = "would remove" if args.dry_run else "removed"
    print(f"{prefix} for run {args.run_id!r}: {summarise(counts)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

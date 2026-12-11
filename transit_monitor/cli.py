"""Command-line interface for local GTFS validation, comparison, and synthetic demo."""

from __future__ import annotations

import argparse
import datetime as dt
import io
import sys
import tempfile
from pathlib import Path

from transit_monitor.compare import FeedMonitorStore, compare_feeds
from transit_monitor.fixtures import build_demo_fixtures
from transit_monitor.gtfs import FeedSummary, FeedValidationError, load_and_validate_feed


def _parse_as_of(raw: str | None) -> dt.date:
    if raw is None:
        return dt.date.today()
    try:
        return dt.date.fromisoformat(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid --as-of date '{raw}'; expected YYYY-MM-DD."
        ) from exc


def _print_summary(summary: FeedSummary, *, indent: str = "  ") -> None:
    print(f"{indent}Canonical SHA-256: {summary.canonical_sha256[:12]}")
    print(
        f"{indent}Counts: {len(summary.routes)} routes, {len(summary.stops)} stops, "
        f"{len(summary.trips)} scheduled trips, {summary.stop_time_count} stop_times"
    )
    if summary.has_upcoming_service and summary.next_service_date and summary.last_service_date:
        print(
            f"{indent}Upcoming service (as of {summary.as_of.isoformat()}): "
            f"{summary.next_service_date.isoformat()} through {summary.last_service_date.isoformat()}"
        )
    for warning in summary.warnings:
        print(f"{indent}{warning}")


def _cmd_validate(path: str, as_of: dt.date) -> int:
    try:
        summary = load_and_validate_feed(Path(path), as_of=as_of)
    except FeedValidationError as exc:
        print(f"INVALID: {path}", file=sys.stderr)
        for err in exc.errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(f"VALID: {path}")
    _print_summary(summary)
    return 0


def _cmd_compare(old_path: str, new_path: str, as_of: dt.date) -> int:
    try:
        old_feed = load_and_validate_feed(Path(old_path), as_of=as_of)
    except FeedValidationError as exc:
        print(f"INVALID: {old_path}", file=sys.stderr)
        for err in exc.errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    try:
        new_feed = load_and_validate_feed(Path(new_path), as_of=as_of)
    except FeedValidationError as exc:
        print(f"INVALID: {new_path}", file=sys.stderr)
        for err in exc.errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    diff = compare_feeds(old_feed, new_feed)
    for line in diff.format_lines():
        print(line)
    for warning in new_feed.warnings:
        print(warning)
    return 0


def _cmd_demo(as_of: dt.date) -> int:
    fixtures = build_demo_fixtures()
    print(f"SYNTHETIC OFFLINE DEMO (as of {as_of.isoformat()})")
    print("Note: Uses synthetic in-memory GTFS ZIP fixtures; no live GCRTA data is fetched.")
    print()

    with tempfile.TemporaryDirectory() as tmpdir:
        store = FeedMonitorStore(Path(tmpdir))

        # 1. Baseline
        r1 = store.ingest(io.BytesIO(fixtures["baseline"]), as_of=as_of, label="baseline")
        print(f"1. Baseline [{r1.status}]")
        if r1.summary is not None:
            _print_summary(r1.summary)
        print()

        # 2. Repackaged (same content, different ZIP packaging/order)
        r2 = store.ingest(io.BytesIO(fixtures["repackaged"]), as_of=as_of, label="repackaged")
        bytes_differ = fixtures["baseline"] != fixtures["repackaged"]
        print(f"2. Repackaged [{r2.status}] (raw ZIP bytes differ: {bytes_differ})")
        if r2.diff is not None:
            for line in r2.diff.format_lines():
                print(f"  {line}")
        print()

        # 3. Meaningful change
        r3 = store.ingest(io.BytesIO(fixtures["changed"]), as_of=as_of, label="changed")
        print(f"3. Meaningful change [{r3.status}]")
        if r3.diff is not None:
            for line in r3.diff.format_lines():
                print(f"  {line}")
        saved_after_change = store.load_last_good()
        saved_sha = str(saved_after_change["canonical_sha256"]) if saved_after_change else ""
        print()

        # 4. Rejected malformed snapshot (last-good state preserved)
        r4 = store.ingest(io.BytesIO(fixtures["malformed"]), as_of=as_of, label="malformed")
        print(f"4. Rejected [{r4.status}]")
        for err in r4.errors:
            print(f"  - {err}")
        after_reject = store.load_last_good()
        preserved_sha = str(after_reject["canonical_sha256"]) if after_reject else ""
        if preserved_sha and preserved_sha == saved_sha:
            print(f"  Last-good state preserved (canonical SHA-256: {preserved_sha[:12]}).")

    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="transit_monitor",
        description="Local static GTFS feed validator, comparator, and synthetic offline demo.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo_parser = subparsers.add_parser(
        "demo",
        help="Run the offline synthetic 4-scenario demo (baseline, repackaged, changed, rejected).",
    )
    demo_parser.add_argument(
        "--as-of",
        default=None,
        help="Reference date (YYYY-MM-DD) for upcoming service checks (default: today).",
    )

    validate_parser = subparsers.add_parser(
        "validate",
        help="Validate a local static GTFS ZIP archive without extracting to disk.",
    )
    validate_parser.add_argument("zip_path", help="Path to a local GTFS ZIP archive.")
    validate_parser.add_argument(
        "--as-of",
        default=None,
        help="Reference date (YYYY-MM-DD) for upcoming service checks (default: today).",
    )

    compare_parser = subparsers.add_parser(
        "compare",
        help="Compare two local static GTFS ZIP archives for meaningful content changes.",
    )
    compare_parser.add_argument("old_zip", help="Path to the baseline GTFS ZIP archive.")
    compare_parser.add_argument("new_zip", help="Path to the candidate GTFS ZIP archive.")
    compare_parser.add_argument(
        "--as-of",
        default=None,
        help="Reference date (YYYY-MM-DD) for upcoming service checks (default: today).",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        as_of = _parse_as_of(args.as_of)
    except argparse.ArgumentTypeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    if args.command == "demo":
        return _cmd_demo(as_of)
    if args.command == "validate":
        return _cmd_validate(args.zip_path, as_of)
    if args.command == "compare":
        return _cmd_compare(args.old_zip, args.new_zip, as_of)

    parser.error(f"Unknown command: {args.command}")
    return 2

"""Meaningful static GTFS feed comparison and atomic last-good state persistence."""

from __future__ import annotations

import datetime as dt
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO

from transit_monitor.gtfs import FeedSummary, FeedValidationError, load_and_validate_feed
from transit_monitor.zip_reader import ZipBounds


@dataclass(frozen=True)
class FeedDiff:
    """Structured difference between two validated static GTFS feeds."""

    old_sha256: str
    new_sha256: str
    content_changed: bool
    routes_added: tuple[str, ...]
    routes_removed: tuple[str, ...]
    routes_modified: tuple[str, ...]
    stops_added: tuple[str, ...]
    stops_removed: tuple[str, ...]
    stops_modified: tuple[str, ...]
    trip_count_changes: dict[str, tuple[int, int]]
    scheduled_trip_delta: int

    @property
    def has_changes(self) -> bool:
        return self.content_changed

    def format_lines(self) -> list[str]:
        if not self.has_changes:
            return [
                f"No meaningful changes (canonical table digest unchanged: {self.new_sha256[:12]})."
            ]
        lines = [
            f"Feed changed ({self.old_sha256[:12]} -> {self.new_sha256[:12]}):",
            f"  Scheduled trips delta: {self.scheduled_trip_delta:+d}",
        ]
        if self.routes_added:
            lines.append(f"  Routes added ({len(self.routes_added)}): {', '.join(self.routes_added)}")
        if self.routes_removed:
            lines.append(f"  Routes removed ({len(self.routes_removed)}): {', '.join(self.routes_removed)}")
        if self.routes_modified:
            lines.append(f"  Routes modified ({len(self.routes_modified)}): {', '.join(self.routes_modified)}")
        if self.stops_added:
            lines.append(f"  Stops added ({len(self.stops_added)}): {', '.join(self.stops_added)}")
        if self.stops_removed:
            lines.append(f"  Stops removed ({len(self.stops_removed)}): {', '.join(self.stops_removed)}")
        if self.stops_modified:
            lines.append(f"  Stops modified ({len(self.stops_modified)}): {', '.join(self.stops_modified)}")
        if self.trip_count_changes:
            lines.append("  Scheduled trips by route changed:")
            for rid, (old_n, new_n) in sorted(self.trip_count_changes.items()):
                lines.append(f"    - route {rid}: {old_n} -> {new_n} ({new_n - old_n:+d} scheduled trips)")
        if (
            not self.routes_added
            and not self.routes_removed
            and not self.routes_modified
            and not self.stops_added
            and not self.stops_removed
            and not self.stops_modified
            and not self.trip_count_changes
        ):
            lines.append("  Other table fields changed (e.g., stop_times, calendar, or agency details).")
        return lines


def _as_summary_dict(feed: FeedSummary | dict[str, Any]) -> dict[str, Any]:
    return feed.to_dict() if isinstance(feed, FeedSummary) else feed


def compare_feeds(
    old_feed: FeedSummary | dict[str, Any],
    new_feed: FeedSummary | dict[str, Any],
) -> FeedDiff:
    """Compare two validated GTFS feeds (ignoring ZIP packaging, row order, and column order)."""
    old_d = _as_summary_dict(old_feed)
    new_d = _as_summary_dict(new_feed)

    old_sha = str(old_d["canonical_sha256"])
    new_sha = str(new_d["canonical_sha256"])
    if old_sha == new_sha:
        return FeedDiff(
            old_sha256=old_sha,
            new_sha256=new_sha,
            content_changed=False,
            routes_added=(),
            routes_removed=(),
            routes_modified=(),
            stops_added=(),
            stops_removed=(),
            stops_modified=(),
            trip_count_changes={},
            scheduled_trip_delta=0,
        )

    old_routes: dict[str, dict[str, str]] = old_d["routes"]
    new_routes: dict[str, dict[str, str]] = new_d["routes"]
    routes_added = tuple(sorted(set(new_routes) - set(old_routes)))
    routes_removed = tuple(sorted(set(old_routes) - set(new_routes)))
    routes_modified = tuple(
        sorted(
            rid
            for rid in (set(old_routes) & set(new_routes))
            if old_routes[rid] != new_routes[rid]
        )
    )

    old_stops: dict[str, dict[str, str]] = old_d["stops"]
    new_stops: dict[str, dict[str, str]] = new_d["stops"]
    stops_added = tuple(sorted(set(new_stops) - set(old_stops)))
    stops_removed = tuple(sorted(set(old_stops) - set(new_stops)))
    stops_modified = tuple(
        sorted(
            sid
            for sid in (set(old_stops) & set(new_stops))
            if old_stops[sid] != new_stops[sid]
        )
    )

    old_trips_by_route: dict[str, int] = old_d["scheduled_trips_by_route"]
    new_trips_by_route: dict[str, int] = new_d["scheduled_trips_by_route"]
    trip_count_changes: dict[str, tuple[int, int]] = {}
    for rid in sorted(set(old_trips_by_route) | set(new_trips_by_route)):
        old_n = int(old_trips_by_route.get(rid, 0))
        new_n = int(new_trips_by_route.get(rid, 0))
        if old_n != new_n:
            trip_count_changes[rid] = (old_n, new_n)

    scheduled_trip_delta = int(new_d["scheduled_trip_count"]) - int(old_d["scheduled_trip_count"])

    return FeedDiff(
        old_sha256=old_sha,
        new_sha256=new_sha,
        content_changed=True,
        routes_added=routes_added,
        routes_removed=routes_removed,
        routes_modified=routes_modified,
        stops_added=stops_added,
        stops_removed=stops_removed,
        stops_modified=stops_modified,
        trip_count_changes=trip_count_changes,
        scheduled_trip_delta=scheduled_trip_delta,
    )


@dataclass(frozen=True)
class IngestResult:
    """Result of validating and optionally recording a GTFS snapshot."""

    accepted: bool
    status: str  # "baseline" | "unchanged" | "changed" | "rejected"
    label: str
    summary: FeedSummary | None = None
    diff: FeedDiff | None = None
    errors: tuple[str, ...] = ()


class FeedMonitorStore:
    """Persists the last known good feed summary atomically; never overwrites on invalid input."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = Path(state_dir)
        self.state_file = self.state_dir / "last_good_state.json"

    def load_last_good(self) -> dict[str, Any] | None:
        if not self.state_file.exists():
            return None
        return json.loads(self.state_file.read_text(encoding="utf-8"))

    def _save_last_good(self, payload: dict[str, Any]) -> None:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        tmp_path = self.state_dir / f".last_good_state.{os.getpid()}.tmp"
        tmp_path.write_text(
            json.dumps(payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp_path, self.state_file)

    def ingest(
        self,
        source: str | Path | BinaryIO,
        *,
        as_of: dt.date | None = None,
        bounds: ZipBounds = ZipBounds(),
        label: str = "snapshot",
    ) -> IngestResult:
        try:
            summary = load_and_validate_feed(source, as_of=as_of, bounds=bounds)
        except FeedValidationError as exc:
            return IngestResult(
                accepted=False,
                status="rejected",
                label=label,
                errors=exc.errors,
            )

        previous = self.load_last_good()
        record = summary.to_dict()
        record["label"] = label

        if previous is None:
            self._save_last_good(record)
            return IngestResult(
                accepted=True,
                status="baseline",
                label=label,
                summary=summary,
            )

        diff = compare_feeds(previous, summary)
        if not diff.has_changes:
            return IngestResult(
                accepted=True,
                status="unchanged",
                label=label,
                summary=summary,
                diff=diff,
            )

        self._save_last_good(record)
        return IngestResult(
            accepted=True,
            status="changed",
            label=label,
            summary=summary,
            diff=diff,
        )

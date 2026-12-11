"""Static GTFS structural validation, service calendar evaluation, and canonical digest."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from transit_monitor.zip_reader import (
    StreamedZipArchive,
    TableData,
    ZipBounds,
    ZipFormatError,
    ZipLimitError,
    open_gtfs_zip_streamed,
)

REQUIRED_TABLES: tuple[str, ...] = (
    "agency.txt",
    "routes.txt",
    "stops.txt",
    "trips.txt",
    "stop_times.txt",
)

WEEKDAY_COLUMNS: tuple[str, ...] = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)

_MAX_SQLITE_INT64 = (1 << 63) - 1
_MAX_STOP_TIMES_ERRORS = 100


def _parse_stop_sequence(raw: str) -> int | None:
    """Parse an ASCII non-negative integer that fits in SQLite signed 64-bit INTEGER."""
    if not raw or not raw.isascii() or not raw.isdigit():
        return None
    stripped = raw.lstrip("0") or "0"
    if len(stripped) > 19:
        return None
    val = int(stripped)
    if val > _MAX_SQLITE_INT64:
        return None
    return val


class FeedValidationError(ValueError):
    """Raised when a GTFS feed fails structural or referential validation."""

    def __init__(self, errors: list[str]) -> None:
        self.errors = tuple(errors)
        super().__init__("; ".join(errors))


@dataclass(frozen=True)
class CalendarRule:
    service_id: str
    weekdays: tuple[bool, bool, bool, bool, bool, bool, bool]
    start_date: dt.date
    end_date: dt.date


@dataclass(frozen=True)
class FeedSummary:
    """Validated, normalized representation of a static GTFS feed."""

    canonical_sha256: str
    as_of: dt.date
    agencies: dict[str, dict[str, str]]
    routes: dict[str, dict[str, str]]
    stops: dict[str, dict[str, str]]
    trips: dict[str, dict[str, str]]
    scheduled_trips_by_route: dict[str, int]
    stop_time_count: int
    service_ids: frozenset[str]
    has_upcoming_service: bool
    next_service_date: dt.date | None
    last_service_date: dt.date | None
    warnings: list[str]

    def to_dict(self) -> dict[str, object]:
        return {
            "canonical_sha256": self.canonical_sha256,
            "as_of": self.as_of.isoformat(),
            "agency_count": len(self.agencies),
            "route_count": len(self.routes),
            "stop_count": len(self.stops),
            "scheduled_trip_count": len(self.trips),
            "stop_time_count": self.stop_time_count,
            "service_count": len(self.service_ids),
            "has_upcoming_service": self.has_upcoming_service,
            "next_service_date": self.next_service_date.isoformat() if self.next_service_date else None,
            "last_service_date": self.last_service_date.isoformat() if self.last_service_date else None,
            "scheduled_trips_by_route": dict(sorted(self.scheduled_trips_by_route.items())),
            "routes": {k: dict(sorted(v.items())) for k, v in sorted(self.routes.items())},
            "stops": {k: dict(sorted(v.items())) for k, v in sorted(self.stops.items())},
            "warnings": list(self.warnings),
        }


def _parse_gtfs_date(raw: str) -> dt.date | None:
    if len(raw) != 8 or not raw.isdigit():
        return None
    try:
        return dt.date(int(raw[0:4]), int(raw[4:6]), int(raw[6:8]))
    except ValueError:
        return None


def _require_columns(table: TableData, required: tuple[str, ...], errors: list[str]) -> bool:
    missing = [col for col in required if col not in table.columns]
    if missing:
        errors.append(f"{table.name}: missing required column(s): {', '.join(missing)}")
        return False
    return True


def _canonical_table_digest(
    tables: dict[str, TableData],
    *,
    precomputed_digests: dict[str, str] | None = None,
) -> str:
    """Compute a deterministic SHA-256 digest over table contents independent of ZIP metadata, column order, or row order."""
    hasher = hashlib.sha256()
    precomputed = precomputed_digests or {}
    for table_name in sorted(set(tables.keys()) | set(precomputed.keys())):
        if table_name in precomputed:
            payload = json.dumps(
                {"table": table_name, "digest": precomputed[table_name]},
                separators=(",", ":"),
                ensure_ascii=True,
            )
            hasher.update(payload.encode("utf-8"))
            hasher.update(b"\n")
            continue
        table = tables[table_name]
        sorted_cols = sorted(table.columns)
        canonical_rows = sorted(
            tuple(row.get(col, "") for col in sorted_cols) for row in table.rows
        )
        payload = json.dumps(
            {"table": table_name, "columns": sorted_cols, "rows": canonical_rows},
            separators=(",", ":"),
            ensure_ascii=True,
        )
        hasher.update(payload.encode("utf-8"))
        hasher.update(b"\n")
    return hasher.hexdigest()


def _validate_and_hash_stop_times(
    archive: StreamedZipArchive,
    *,
    trips: dict[str, dict[str, str]],
    stops: dict[str, dict[str, str]],
    errors: list[str],
) -> tuple[int, str]:
    """Stream stop_times.txt with bounded memory to validate references, detect duplicates, and compute an order-independent digest."""
    batch_size = 25_000
    trip_id_to_int: dict[str, int] = {tid: i for i, tid in enumerate(trips)}
    int_to_trip_id: list[str] = list(trips.keys())
    stop_time_error_count = 0
    stop_time_errors_capped = False

    def _add_error(msg: str) -> None:
        nonlocal stop_time_error_count, stop_time_errors_capped
        if stop_time_error_count < _MAX_STOP_TIMES_ERRORS:
            errors.append(msg)
            stop_time_error_count += 1
        elif not stop_time_errors_capped:
            errors.append(
                f"stop_times.txt: additional validation errors omitted (cap of {_MAX_STOP_TIMES_ERRORS} reached)."
            )
            stop_time_errors_capped = True

    with archive.stream_table("stop_times.txt") as (columns, row_iter):
        missing = [col for col in ("trip_id", "stop_id", "stop_sequence") if col not in columns]
        if missing:
            errors.append(f"stop_times.txt: missing required column(s): {', '.join(missing)}")
            return 0, ""

        col_idx = {col: i for i, col in enumerate(columns)}
        tid_i = col_idx["trip_id"]
        stop_i = col_idx["stop_id"]
        seq_i = col_idx["stop_sequence"]

        sorted_cols = sorted(columns)
        sorted_indices = tuple(col_idx[col] for col in sorted_cols)
        dumps = json.dumps
        sha256 = hashlib.sha256

        row_count = 0
        with tempfile.TemporaryDirectory(prefix="gtfs_stop_times_") as tmpdir:
            db_path = Path(tmpdir) / "stop_times.sqlite3"
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA synchronous = OFF")
                conn.execute("PRAGMA journal_mode = OFF")
                conn.execute("PRAGMA temp_store = FILE")
                conn.execute("PRAGMA cache_size = -16000")
                conn.execute(
                    "CREATE TABLE stop_time_keys ("
                    "trip_idx INTEGER NOT NULL, "
                    "stop_sequence INTEGER NOT NULL, "
                    "row_idx INTEGER NOT NULL)"
                )
                conn.execute("CREATE TABLE stop_time_hashes (row_hash BLOB NOT NULL)")

                key_batch: list[tuple[int, int, int]] = []
                hash_batch: list[tuple[bytes]] = []

                for idx, row in enumerate(row_iter, start=2):
                    row_count += 1
                    tid = row[tid_i]
                    stop_id = row[stop_i]
                    seq_raw = row[seq_i]

                    if tid not in trips:
                        _add_error(f"stop_times.txt row {idx}: references unknown trip_id '{tid}'.")
                    if stop_id not in stops:
                        _add_error(f"stop_times.txt row {idx}: references unknown stop_id '{stop_id}'.")

                    seq = _parse_stop_sequence(seq_raw)
                    if seq is None:
                        seq_display = seq_raw if len(seq_raw) <= 32 else f"{seq_raw[:29]}..."
                        _add_error(f"stop_times.txt row {idx}: invalid stop_sequence '{seq_display}'.")
                    else:
                        t_idx = trip_id_to_int.get(tid)
                        if t_idx is None:
                            t_idx = len(int_to_trip_id)
                            trip_id_to_int[tid] = t_idx
                            int_to_trip_id.append(tid)
                        key_batch.append((t_idx, seq, idx))

                    canonical_row = [row[i] for i in sorted_indices]
                    row_hash = sha256(
                        dumps(canonical_row, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
                    ).digest()
                    hash_batch.append((row_hash,))

                    if len(hash_batch) >= batch_size:
                        if key_batch:
                            conn.executemany(
                                "INSERT INTO stop_time_keys (trip_idx, stop_sequence, row_idx) VALUES (?, ?, ?)",
                                key_batch,
                            )
                            key_batch.clear()
                        conn.executemany(
                            "INSERT INTO stop_time_hashes (row_hash) VALUES (?)",
                            hash_batch,
                        )
                        hash_batch.clear()

                if key_batch:
                    conn.executemany(
                        "INSERT INTO stop_time_keys (trip_idx, stop_sequence, row_idx) VALUES (?, ?, ?)",
                        key_batch,
                    )
                    key_batch.clear()
                if hash_batch:
                    conn.executemany(
                        "INSERT INTO stop_time_hashes (row_hash) VALUES (?)",
                        hash_batch,
                    )
                    hash_batch.clear()

                if row_count == 0:
                    errors.append("stop_times.txt: must contain at least one row.")

                # Detect duplicate (trip_id, stop_sequence) keys with bounded memory
                dup_cursor = conn.execute(
                    "SELECT trip_idx, stop_sequence, row_idx "
                    "FROM stop_time_keys "
                    "WHERE (trip_idx, stop_sequence) IN ("
                    "  SELECT trip_idx, stop_sequence "
                    "  FROM stop_time_keys "
                    "  GROUP BY trip_idx, stop_sequence "
                    "  HAVING COUNT(*) > 1"
                    ") "
                    "ORDER BY row_idx"
                )
                seen_dup: set[tuple[int, int]] = set()
                for t_idx, seq, dup_row_idx in dup_cursor:
                    pair = (t_idx, seq)
                    if pair in seen_dup:
                        _add_error(
                            f"stop_times.txt row {dup_row_idx}: duplicate stop_sequence {seq} "
                            f"for trip '{int_to_trip_id[t_idx]}'."
                        )
                    else:
                        seen_dup.add(pair)

                if errors:
                    return row_count, ""

                # Compute order-independent canonical digest from sorted per-row SHA-256 digests
                table_hasher = hashlib.sha256()
                header_payload = json.dumps(
                    {"table": "stop_times.txt", "columns": sorted_cols, "row_hash_alg": "sha256"},
                    separators=(",", ":"),
                    ensure_ascii=True,
                )
                table_hasher.update(header_payload.encode("utf-8"))
                table_hasher.update(b"\n")

                hash_cursor = conn.execute("SELECT row_hash FROM stop_time_hashes ORDER BY row_hash")
                while True:
                    chunk = hash_cursor.fetchmany(10_000)
                    if not chunk:
                        break
                    for (rh,) in chunk:
                        table_hasher.update(rh)

                return row_count, table_hasher.hexdigest()
            finally:
                conn.close()


def _find_upcoming_service_bounds(
    *,
    used_service_ids: set[str],
    calendars: dict[str, CalendarRule],
    added_dates: dict[str, set[dt.date]],
    removed_dates: dict[str, set[dt.date]],
    as_of: dt.date,
) -> tuple[dt.date | None, dt.date | None]:
    """Return (earliest_upcoming_date, latest_upcoming_date) on or after `as_of` across referenced services."""
    earliest: dt.date | None = None
    latest: dt.date | None = None

    for sid in used_service_ids:
        removed = removed_dates.get(sid, set())
        added = added_dates.get(sid, set())

        # Check explicit additions (exception_type=1) on or after as_of
        for d in added:
            if d >= as_of:
                if earliest is None or d < earliest:
                    earliest = d
                if latest is None or d > latest:
                    latest = d

        # Check regular calendar rules on or after as_of
        rule = calendars.get(sid)
        if rule is None or rule.end_date < as_of or not any(rule.weekdays):
            continue

        start = max(rule.start_date, as_of)
        # Find earliest active non-removed date in [start, rule.end_date]
        cur = start
        while cur <= rule.end_date:
            if rule.weekdays[cur.weekday()] and cur not in removed:
                if earliest is None or cur < earliest:
                    earliest = cur
                break
            cur += dt.timedelta(days=1)

        # Find latest active non-removed date in [start, rule.end_date]
        cur = rule.end_date
        while cur >= start:
            if rule.weekdays[cur.weekday()] and cur not in removed:
                if latest is None or cur > latest:
                    latest = cur
                break
            cur -= dt.timedelta(days=1)

    return earliest, latest


def load_and_validate_feed(
    source: str | Path | BinaryIO,
    *,
    as_of: dt.date | None = None,
    bounds: ZipBounds = ZipBounds(),
) -> FeedSummary:
    """Load a static GTFS ZIP from path or file-like object and validate core tables and references."""
    check_date = as_of or dt.date.today()

    try:
        with open_gtfs_zip_streamed(source, bounds=bounds) as archive:
            tables = archive.tables
            present_tables = set(tables.keys()) | set(archive.deferred_members.keys())
            errors: list[str] = []

            for req in REQUIRED_TABLES:
                if req not in present_tables:
                    errors.append(f"Missing required table: {req}")

            has_calendar = "calendar.txt" in tables
            has_calendar_dates = "calendar_dates.txt" in tables
            if not has_calendar and not has_calendar_dates:
                errors.append(
                    "Missing service calendar: at least one of calendar.txt or calendar_dates.txt is required."
                )

            if errors:
                raise FeedValidationError(errors)

            # 1. agency.txt
            agency_table = tables["agency.txt"]
            agencies: dict[str, dict[str, str]] = {}
            if _require_columns(agency_table, ("agency_name", "agency_url", "agency_timezone"), errors):
                if not agency_table.rows:
                    errors.append("agency.txt: must contain at least one row.")
                for idx, row in enumerate(agency_table.rows, start=2):
                    if not row.get("agency_name") or not row.get("agency_url") or not row.get("agency_timezone"):
                        errors.append(
                            f"agency.txt row {idx}: agency_name, agency_url, and agency_timezone are required."
                        )
                    aid = row.get("agency_id", "")
                    key = aid or f"__default_{idx}"
                    if aid and aid in agencies:
                        errors.append(f"agency.txt row {idx}: duplicate agency_id '{aid}'.")
                    agencies[key] = row

            # 2. routes.txt
            routes_table = tables["routes.txt"]
            routes: dict[str, dict[str, str]] = {}
            if _require_columns(routes_table, ("route_id", "route_type"), errors):
                has_name_col = "route_short_name" in routes_table.columns or "route_long_name" in routes_table.columns
                if not has_name_col:
                    errors.append("routes.txt: must include route_short_name or route_long_name column.")
                if not routes_table.rows:
                    errors.append("routes.txt: must contain at least one row.")
                known_agency_ids = {k for k in agencies if not k.startswith("__default_")}
                for idx, row in enumerate(routes_table.rows, start=2):
                    rid = row.get("route_id", "")
                    if not rid:
                        errors.append(f"routes.txt row {idx}: route_id is required.")
                        continue
                    if rid in routes:
                        errors.append(f"routes.txt row {idx}: duplicate route_id '{rid}'.")
                        continue
                    if not row.get("route_short_name") and not row.get("route_long_name"):
                        errors.append(
                            f"routes.txt row {idx}: route '{rid}' must have route_short_name or route_long_name."
                        )
                    if not row.get("route_type", "").isdigit():
                        errors.append(
                            f"routes.txt row {idx}: route '{rid}' has invalid route_type '{row.get('route_type', '')}'."
                        )
                    route_agency = row.get("agency_id", "")
                    if route_agency and route_agency not in known_agency_ids:
                        errors.append(
                            f"routes.txt row {idx}: route '{rid}' references unknown agency_id '{route_agency}'."
                        )
                    routes[rid] = row

            # 3. stops.txt
            stops_table = tables["stops.txt"]
            stops: dict[str, dict[str, str]] = {}
            if _require_columns(stops_table, ("stop_id", "stop_name"), errors):
                if not stops_table.rows:
                    errors.append("stops.txt: must contain at least one row.")
                for idx, row in enumerate(stops_table.rows, start=2):
                    sid = row.get("stop_id", "")
                    if not sid:
                        errors.append(f"stops.txt row {idx}: stop_id is required.")
                        continue
                    if sid in stops:
                        errors.append(f"stops.txt row {idx}: duplicate stop_id '{sid}'.")
                        continue
                    if not row.get("stop_name"):
                        errors.append(f"stops.txt row {idx}: stop '{sid}' missing stop_name.")
                    for coord_col, limit in (("stop_lat", 90.0), ("stop_lon", 180.0)):
                        raw_coord = row.get(coord_col, "")
                        if raw_coord:
                            try:
                                val = float(raw_coord)
                                if not (-limit <= val <= limit):
                                    errors.append(f"stops.txt row {idx}: {coord_col} '{raw_coord}' out of range.")
                            except ValueError:
                                errors.append(f"stops.txt row {idx}: {coord_col} '{raw_coord}' is not a valid number.")
                    stops[sid] = row

            # 4. calendar.txt & calendar_dates.txt
            calendars: dict[str, CalendarRule] = {}
            added_dates: dict[str, set[dt.date]] = {}
            removed_dates: dict[str, set[dt.date]] = {}
            defined_services: set[str] = set()

            if has_calendar:
                cal_table = tables["calendar.txt"]
                req_cal_cols = ("service_id", *WEEKDAY_COLUMNS, "start_date", "end_date")
                if _require_columns(cal_table, req_cal_cols, errors):
                    for idx, row in enumerate(cal_table.rows, start=2):
                        service_id = row.get("service_id", "")
                        if not service_id:
                            errors.append(f"calendar.txt row {idx}: service_id is required.")
                            continue
                        if service_id in calendars:
                            errors.append(f"calendar.txt row {idx}: duplicate service_id '{service_id}'.")
                            continue
                        flags: list[bool] = []
                        bad_flag = False
                        for wcol in WEEKDAY_COLUMNS:
                            val = row.get(wcol, "")
                            if val not in ("0", "1"):
                                errors.append(f"calendar.txt row {idx}: {wcol} must be 0 or 1, got '{val}'.")
                                bad_flag = True
                            else:
                                flags.append(val == "1")
                        start_d = _parse_gtfs_date(row.get("start_date", ""))
                        end_d = _parse_gtfs_date(row.get("end_date", ""))
                        if start_d is None or end_d is None:
                            errors.append(
                                f"calendar.txt row {idx}: invalid start_date or end_date (expected YYYYMMDD)."
                            )
                            continue
                        if end_d < start_d:
                            errors.append(f"calendar.txt row {idx}: end_date {end_d} precedes start_date {start_d}.")
                            continue
                        if not bad_flag:
                            calendars[service_id] = CalendarRule(
                                service_id=service_id,
                                weekdays=(flags[0], flags[1], flags[2], flags[3], flags[4], flags[5], flags[6]),
                                start_date=start_d,
                                end_date=end_d,
                            )
                            defined_services.add(service_id)

            if has_calendar_dates:
                cd_table = tables["calendar_dates.txt"]
                if _require_columns(cd_table, ("service_id", "date", "exception_type"), errors):
                    seen_pair: set[tuple[str, dt.date]] = set()
                    for idx, row in enumerate(cd_table.rows, start=2):
                        service_id = row.get("service_id", "")
                        if not service_id:
                            errors.append(f"calendar_dates.txt row {idx}: service_id is required.")
                            continue
                        exc_date = _parse_gtfs_date(row.get("date", ""))
                        if exc_date is None:
                            errors.append(
                                f"calendar_dates.txt row {idx}: invalid date '{row.get('date', '')}' (expected YYYYMMDD)."
                            )
                            continue
                        exc_type = row.get("exception_type", "")
                        if exc_type not in ("1", "2"):
                            errors.append(
                                f"calendar_dates.txt row {idx}: exception_type must be 1 or 2, got '{exc_type}'."
                            )
                            continue
                        pair = (service_id, exc_date)
                        if pair in seen_pair:
                            errors.append(
                                f"calendar_dates.txt row {idx}: duplicate exception for ({service_id}, {exc_date})."
                            )
                            continue
                        seen_pair.add(pair)
                        defined_services.add(service_id)
                        if exc_type == "1":
                            added_dates.setdefault(service_id, set()).add(exc_date)
                        else:
                            removed_dates.setdefault(service_id, set()).add(exc_date)

            # 5. trips.txt
            trips_table = tables["trips.txt"]
            trips: dict[str, dict[str, str]] = {}
            scheduled_trips_by_route: dict[str, int] = {rid: 0 for rid in routes}
            used_service_ids: set[str] = set()
            if _require_columns(trips_table, ("route_id", "service_id", "trip_id"), errors):
                if not trips_table.rows:
                    errors.append("trips.txt: must contain at least one row.")
                for idx, row in enumerate(trips_table.rows, start=2):
                    tid = row.get("trip_id", "")
                    rid = row.get("route_id", "")
                    sid = row.get("service_id", "")
                    if not tid:
                        errors.append(f"trips.txt row {idx}: trip_id is required.")
                        continue
                    if tid in trips:
                        errors.append(f"trips.txt row {idx}: duplicate trip_id '{tid}'.")
                        continue
                    if rid not in routes:
                        errors.append(f"trips.txt row {idx}: trip '{tid}' references unknown route_id '{rid}'.")
                    if sid not in defined_services:
                        errors.append(f"trips.txt row {idx}: trip '{tid}' references unknown service_id '{sid}'.")
                    trips[tid] = row
                    if rid in scheduled_trips_by_route:
                        scheduled_trips_by_route[rid] += 1
                    used_service_ids.add(sid)

            # 6. stop_times.txt (streamed with bounded memory)
            stop_time_count, stop_times_digest = _validate_and_hash_stop_times(
                archive,
                trips=trips,
                stops=stops,
                errors=errors,
            )
    except (ZipFormatError, ZipLimitError) as exc:
        raise FeedValidationError([str(exc)]) from exc

    if errors:
        raise FeedValidationError(errors)

    next_date, last_date = _find_upcoming_service_bounds(
        used_service_ids=used_service_ids,
        calendars=calendars,
        added_dates=added_dates,
        removed_dates=removed_dates,
        as_of=check_date,
    )

    warnings: list[str] = []
    has_upcoming = next_date is not None
    if not has_upcoming:
        warnings.append(
            f"Warning: no upcoming service (scheduled trips) found on or after {check_date.isoformat()}."
        )

    return FeedSummary(
        canonical_sha256=_canonical_table_digest(
            tables,
            precomputed_digests={"stop_times.txt": stop_times_digest},
        ),
        as_of=check_date,
        agencies=agencies,
        routes=routes,
        stops=stops,
        trips=trips,
        scheduled_trips_by_route=scheduled_trips_by_route,
        stop_time_count=stop_time_count,
        service_ids=frozenset(defined_services),
        has_upcoming_service=has_upcoming,
        next_service_date=next_date,
        last_service_date=last_date,
        warnings=warnings,
    )

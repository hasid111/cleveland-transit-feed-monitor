"""Synthetic, offline GTFS ZIP fixtures for local demos and CLI tests.

All fixture data in this module is synthetic and does not include or redistribute
live Greater Cleveland Regional Transit Authority (GCRTA) feed files.
"""

from __future__ import annotations

import io
import zipfile


def _build_zip_bytes(
    files: dict[str, str],
    *,
    compression: int = zipfile.ZIP_DEFLATED,
    date_time: tuple[int, int, int, int, int, int] = (2026, 12, 1, 0, 0, 0),
) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=compression) as zf:
        for name, content in files.items():
            info = zipfile.ZipInfo(name, date_time=date_time)
            info.compress_type = compression
            zf.writestr(info, content.encode("utf-8"))
    return buf.getvalue()


def _baseline_tables() -> dict[str, str]:
    return {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\n"
            "SYN_CLE,Synthetic Cleveland Transit Demo,https://example.invalid,America/New_York\n"
        ),
        "routes.txt": (
            "route_id,agency_id,route_short_name,route_long_name,route_type\n"
            "RED,SYN_CLE,RED,Synthetic Red Line,1\n"
            "HL,SYN_CLE,HL,Synthetic HealthLine,3\n"
        ),
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon\n"
            "S1,Tower City (Synthetic),41.4975,-81.6939\n"
            "S2,University Circle (Synthetic),41.5082,-81.6085\n"
            "S3,Public Square (Synthetic),41.4995,-81.6941\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "WKDAY,1,1,1,1,1,0,0,20261201,20261231\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign\n"
            "RED,WKDAY,T_RED_1,Eastbound\n"
            "HL,WKDAY,T_HL_1,Euclid Corridor\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T_RED_1,08:00:00,08:00:00,S1,1\n"
            "T_RED_1,08:15:00,08:15:00,S2,2\n"
            "T_HL_1,08:05:00,08:05:00,S3,1\n"
            "T_HL_1,08:25:00,08:25:00,S2,2\n"
        ),
    }


def build_demo_fixtures() -> dict[str, bytes]:
    """Build four in-memory synthetic GTFS ZIP archives for demo and CLI tests.

    Returns a mapping with keys:
      - ``baseline``: valid synthetic GTFS snapshot active in December 2026.
      - ``repackaged``: identical table contents with different ZIP metadata,
        member order, compression, column order, and row order.
      - ``changed``: valid snapshot adding a stop and an additional scheduled trip.
      - ``malformed``: invalid snapshot with a broken route reference.
    """
    baseline_tables = _baseline_tables()
    baseline_zip = _build_zip_bytes(
        baseline_tables,
        compression=zipfile.ZIP_STORED,
        date_time=(2026, 12, 1, 6, 0, 0),
    )

    repackaged_tables = dict(reversed(list(baseline_tables.items())))
    repackaged_tables["stops.txt"] = (
        "stop_lon,stop_lat,stop_name,stop_id\n"
        "-81.6941,41.4995,Public Square (Synthetic),S3\n"
        "-81.6085,41.5082,University Circle (Synthetic),S2\n"
        "-81.6939,41.4975,Tower City (Synthetic),S1\n"
    )
    repackaged_zip = _build_zip_bytes(
        repackaged_tables,
        compression=zipfile.ZIP_DEFLATED,
        date_time=(2026, 12, 11, 12, 0, 0),
    )

    changed_tables = _baseline_tables()
    changed_tables["stops.txt"] += "S4,Windermere (Synthetic),41.5327,-81.5844\n"
    changed_tables["trips.txt"] += "RED,WKDAY,T_RED_2,Westbound\n"
    changed_tables["stop_times.txt"] += (
        "T_RED_2,09:00:00,09:00:00,S4,1\n"
        "T_RED_2,09:20:00,09:20:00,S1,2\n"
    )
    changed_zip = _build_zip_bytes(
        changed_tables,
        compression=zipfile.ZIP_DEFLATED,
        date_time=(2026, 12, 11, 14, 0, 0),
    )

    malformed_tables = _baseline_tables()
    malformed_tables["trips.txt"] = (
        "route_id,service_id,trip_id,trip_headsign\n"
        "UNKNOWN_ROUTE,WKDAY,T_BAD_1,Broken Reference\n"
    )
    malformed_zip = _build_zip_bytes(
        malformed_tables,
        compression=zipfile.ZIP_DEFLATED,
        date_time=(2026, 12, 11, 15, 0, 0),
    )

    return {
        "baseline": baseline_zip,
        "repackaged": repackaged_zip,
        "changed": changed_zip,
        "malformed": malformed_zip,
    }

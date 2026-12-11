"""Tests for bounded in-memory ZIP reading and GTFS validation."""

from __future__ import annotations

import datetime as dt
import io
import unittest
import zipfile

from transit_monitor.gtfs import FeedValidationError, load_and_validate_feed
from transit_monitor.zip_reader import ZipBounds, ZipLimitError, read_gtfs_zip


def make_zip_bytes(
    files: dict[str, str | bytes],
    *,
    compression: int = zipfile.ZIP_DEFLATED,
    date_time: tuple[int, int, int, int, int, int] = (2026, 1, 1, 0, 0, 0),
) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=compression) as zf:
        for name, content in files.items():
            info = zipfile.ZipInfo(name, date_time=date_time)
            info.compress_type = compression
            data = content.encode("utf-8") if isinstance(content, str) else content
            zf.writestr(info, data)
    return buf.getvalue()


def minimal_valid_tables() -> dict[str, str]:
    return {
        "agency.txt": (
            "agency_id,agency_name,agency_url,agency_timezone\n"
            "SYN,Synthetic CLE Transit,https://example.invalid,America/New_York\n"
        ),
        "routes.txt": (
            "route_id,agency_id,route_short_name,route_long_name,route_type\n"
            "R1,SYN,1,Red Line Demo,1\n"
        ),
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon\n"
            "S1,Tower City Demo,41.4975,-81.6939\n"
            "S2,University Circle Demo,41.5082,-81.6085\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "WKDAY,1,1,1,1,1,0,0,20261201,20261231\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign\n"
            "R1,WKDAY,T1,Eastbound\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
            "T1,08:15:00,08:15:00,S2,2\n"
        ),
    }


class TestZipReader(unittest.TestCase):
    def test_reads_tables_without_extracting_and_enforces_byte_limit(self) -> None:
        raw = make_zip_bytes(minimal_valid_tables())
        tables = read_gtfs_zip(io.BytesIO(raw))
        self.assertIn("routes.txt", tables)
        self.assertEqual(len(tables["stops.txt"].rows), 2)

        with self.assertRaises(ZipLimitError):
            read_gtfs_zip(io.BytesIO(raw), bounds=ZipBounds(max_total_bytes=100))

    def test_enforces_row_limit(self) -> None:
        tables_dict = minimal_valid_tables()
        tables_dict["stops.txt"] = "stop_id,stop_name,stop_lat,stop_lon\n" + "".join(
            f"S{i},Stop {i},41.5,-81.6\n" for i in range(10)
        )
        raw = make_zip_bytes(tables_dict)
        with self.assertRaises(ZipLimitError):
            read_gtfs_zip(io.BytesIO(raw), bounds=ZipBounds(max_rows_per_table=5))

    def test_handles_utf8_bom(self) -> None:
        tables_dict = minimal_valid_tables()
        tables_dict["agency.txt"] = "\ufeff" + tables_dict["agency.txt"]
        raw = make_zip_bytes(tables_dict)
        tables = read_gtfs_zip(io.BytesIO(raw))
        self.assertIn("agency_id", tables["agency.txt"].columns)


class TestGtfsValidation(unittest.TestCase):
    def test_valid_feed_with_upcoming_service_has_no_warnings(self) -> None:
        raw = make_zip_bytes(minimal_valid_tables())
        feed = load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertEqual(len(feed.routes), 1)
        self.assertEqual(len(feed.stops), 2)
        self.assertEqual(len(feed.trips), 1)
        self.assertEqual(feed.warnings, [])
        self.assertTrue(feed.has_upcoming_service)

    def test_missing_required_table_fails(self) -> None:
        tables = minimal_valid_tables()
        del tables["stops.txt"]
        raw = make_zip_bytes(tables)
        with self.assertRaises(FeedValidationError) as ctx:
            load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertIn("stops.txt", str(ctx.exception))

    def test_missing_both_calendar_tables_fails(self) -> None:
        tables = minimal_valid_tables()
        del tables["calendar.txt"]
        raw = make_zip_bytes(tables)
        with self.assertRaises(FeedValidationError) as ctx:
            load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertIn("calendar", str(ctx.exception).lower())

    def test_calendar_dates_only_is_valid(self) -> None:
        tables = minimal_valid_tables()
        del tables["calendar.txt"]
        tables["calendar_dates.txt"] = (
            "service_id,date,exception_type\n"
            "WKDAY,20261215,1\n"
        )
        raw = make_zip_bytes(tables)
        feed = load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertTrue(feed.has_upcoming_service)
        self.assertEqual(feed.warnings, [])

    def test_broken_references_fail(self) -> None:
        tables = minimal_valid_tables()
        tables["trips.txt"] = (
            "route_id,service_id,trip_id\n"
            "NO_SUCH_ROUTE,WKDAY,T1\n"
        )
        raw = make_zip_bytes(tables)
        with self.assertRaises(FeedValidationError) as ctx:
            load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertIn("NO_SUCH_ROUTE", str(ctx.exception))

        tables2 = minimal_valid_tables()
        tables2["stop_times.txt"] = (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,MISSING_STOP,1\n"
        )
        raw2 = make_zip_bytes(tables2)
        with self.assertRaises(FeedValidationError) as ctx2:
            load_and_validate_feed(io.BytesIO(raw2), as_of=dt.date(2026, 12, 11))
        self.assertIn("MISSING_STOP", str(ctx2.exception))

    def test_warns_when_no_upcoming_service_after_as_of(self) -> None:
        raw = make_zip_bytes(minimal_valid_tables())
        feed = load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2027, 1, 5))
        self.assertFalse(feed.has_upcoming_service)
        self.assertTrue(any("no upcoming service" in w.lower() for w in feed.warnings))

    def test_exception_type_2_removes_only_remaining_upcoming_day(self) -> None:
        tables = minimal_valid_tables()
        # 2026-12-11 is a Friday; calendar runs only 2026-12-11 to 2026-12-11, removed by exception_type=2
        tables["calendar.txt"] = (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "WKDAY,0,0,0,0,1,0,0,20261211,20261211\n"
        )
        tables["calendar_dates.txt"] = (
            "service_id,date,exception_type\n"
            "WKDAY,20261211,2\n"
        )
        raw = make_zip_bytes(tables)
        feed = load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertFalse(feed.has_upcoming_service)
        self.assertTrue(any("no upcoming service" in w.lower() for w in feed.warnings))

    def test_duplicate_stop_sequence_fails_validation(self) -> None:
        tables = minimal_valid_tables()
        tables["stop_times.txt"] = (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
            "T1,08:15:00,08:15:00,S2,1\n"
        )
        raw = make_zip_bytes(tables)
        with self.assertRaises(FeedValidationError) as ctx:
            load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertIn("duplicate stop_sequence 1", str(ctx.exception))

    def test_huge_and_non_ascii_stop_sequences_produce_clean_errors(self) -> None:
        for bad_seq in ("9223372036854775808", "9" * 5000, "²", "١"):
            with self.subTest(bad_seq=bad_seq[:24]):
                tables = minimal_valid_tables()
                tables["stop_times.txt"] = (
                    "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                    f"T1,08:00:00,08:00:00,S1,{bad_seq}\n"
                )
                raw = make_zip_bytes(tables)
                with self.assertRaises(FeedValidationError) as ctx:
                    load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
                self.assertTrue(
                    any("invalid stop_sequence" in err for err in ctx.exception.errors),
                    msg=f"Unexpected errors: {ctx.exception.errors}",
                )

    def test_stop_times_errors_are_capped(self) -> None:
        tables = minimal_valid_tables()
        rows = ["trip_id,arrival_time,departure_time,stop_id,stop_sequence"]
        for i in range(1, 251):
            rows.append(f"MISSING_TRIP_{i},08:00:00,08:00:00,MISSING_STOP_{i},bad")
        tables["stop_times.txt"] = "\n".join(rows) + "\n"
        raw = make_zip_bytes(tables)
        with self.assertRaises(FeedValidationError) as ctx:
            load_and_validate_feed(io.BytesIO(raw), as_of=dt.date(2026, 12, 11))
        self.assertLess(len(ctx.exception.errors), 150)
        self.assertTrue(
            any("additional" in err.lower() or "capped" in err.lower() or "limit" in err.lower() for err in ctx.exception.errors),
            msg=f"Expected truncation notice in errors, got {len(ctx.exception.errors)} errors",
        )


if __name__ == "__main__":
    unittest.main()

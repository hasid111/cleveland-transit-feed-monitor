"""Tests for meaningful GTFS feed comparisons and last-good state preservation."""

from __future__ import annotations

import datetime as dt
import io
import tempfile
import unittest
import zipfile
from pathlib import Path

from transit_monitor.compare import FeedDiff, FeedMonitorStore, compare_feeds
from transit_monitor.gtfs import load_and_validate_feed
from tests.test_gtfs_validation import make_zip_bytes, minimal_valid_tables


class TestCompareAndState(unittest.TestCase):
    def test_repackaged_same_table_data_is_unchanged(self) -> None:
        base_tables = minimal_valid_tables()
        zip_a = make_zip_bytes(
            base_tables,
            compression=zipfile.ZIP_STORED,
            date_time=(2026, 1, 1, 0, 0, 0),
        )

        # Reverse file order, reorder columns & rows in stops.txt, different timestamp & compression
        reordered = dict(reversed(list(base_tables.items())))
        reordered["stops.txt"] = (
            "stop_lon,stop_lat,stop_name,stop_id\n"
            "-81.6085,41.5082,University Circle Demo,S2\n"
            "-81.6939,41.4975,Tower City Demo,S1\n"
        )
        zip_b = make_zip_bytes(
            reordered,
            compression=zipfile.ZIP_DEFLATED,
            date_time=(2026, 12, 11, 12, 30, 0),
        )
        self.assertNotEqual(zip_a, zip_b)

        as_of = dt.date(2026, 12, 11)
        feed_a = load_and_validate_feed(io.BytesIO(zip_a), as_of=as_of)
        feed_b = load_and_validate_feed(io.BytesIO(zip_b), as_of=as_of)

        diff = compare_feeds(feed_a, feed_b)
        self.assertIsInstance(diff, FeedDiff)
        self.assertFalse(diff.has_changes)
        self.assertEqual(diff.routes_added, ())
        self.assertEqual(diff.stops_added, ())
        self.assertEqual(diff.trip_count_changes, {})

    def test_streamed_stop_times_row_and_column_reorder_preserves_digest(self) -> None:
        as_of = dt.date(2026, 12, 11)
        base_tables = minimal_valid_tables()
        reordered_tables = minimal_valid_tables()
        reordered_tables["stop_times.txt"] = (
            "stop_sequence,stop_id,departure_time,arrival_time,trip_id\n"
            "2,S2,08:15:00,08:15:00,T1\n"
            "1,S1,08:00:00,08:00:00,T1\n"
        )

        feed_a = load_and_validate_feed(io.BytesIO(make_zip_bytes(base_tables)), as_of=as_of)
        feed_b = load_and_validate_feed(io.BytesIO(make_zip_bytes(reordered_tables)), as_of=as_of)

        self.assertEqual(feed_a.canonical_sha256, feed_b.canonical_sha256)
        diff = compare_feeds(feed_a, feed_b)
        self.assertFalse(diff.has_changes)

    def test_streamed_stop_times_changed_arrival_time_changes_digest(self) -> None:
        as_of = dt.date(2026, 12, 11)
        base_tables = minimal_valid_tables()
        changed_tables = minimal_valid_tables()
        changed_tables["stop_times.txt"] = (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
            "T1,08:17:00,08:15:00,S2,2\n"
        )

        feed_old = load_and_validate_feed(io.BytesIO(make_zip_bytes(base_tables)), as_of=as_of)
        feed_new = load_and_validate_feed(io.BytesIO(make_zip_bytes(changed_tables)), as_of=as_of)

        self.assertNotEqual(feed_old.canonical_sha256, feed_new.canonical_sha256)
        diff = compare_feeds(feed_old, feed_new)
        self.assertTrue(diff.has_changes)
        self.assertIn("stop_times", "\n".join(diff.format_lines()))

    def test_detects_route_gaining_scheduled_trips_and_stop_added(self) -> None:
        as_of = dt.date(2026, 12, 11)
        t1 = minimal_valid_tables()
        t2 = minimal_valid_tables()
        t2["stops.txt"] += "S3,Windermere Demo,41.5327,-81.5844\n"
        t2["trips.txt"] += "R1,WKDAY,T2,Westbound\n"
        t2["stop_times.txt"] += (
            "T2,09:00:00,09:00:00,S3,1\n"
            "T2,09:20:00,09:20:00,S1,2\n"
        )

        feed_old = load_and_validate_feed(io.BytesIO(make_zip_bytes(t1)), as_of=as_of)
        feed_new = load_and_validate_feed(io.BytesIO(make_zip_bytes(t2)), as_of=as_of)

        diff = compare_feeds(feed_old, feed_new)
        self.assertTrue(diff.has_changes)
        self.assertEqual(diff.stops_added, ("S3",))
        self.assertEqual(diff.trip_count_changes, {"R1": (1, 2)})
        self.assertEqual(diff.scheduled_trip_delta, 1)

    def test_rejected_malformed_snapshot_preserves_last_good_state(self) -> None:
        as_of = dt.date(2026, 12, 11)
        good_zip = make_zip_bytes(minimal_valid_tables())
        bad_tables = minimal_valid_tables()
        bad_tables["trips.txt"] = "route_id,service_id,trip_id\nBAD_ROUTE,WKDAY,T1\n"
        bad_zip = make_zip_bytes(bad_tables)

        with tempfile.TemporaryDirectory() as tmpdir:
            store = FeedMonitorStore(Path(tmpdir))
            r1 = store.ingest(io.BytesIO(good_zip), as_of=as_of, label="baseline")
            self.assertTrue(r1.accepted)
            self.assertEqual(r1.status, "baseline")

            good_hash = store.load_last_good()["canonical_sha256"]

            r2 = store.ingest(io.BytesIO(bad_zip), as_of=as_of, label="malformed")
            self.assertFalse(r2.accepted)
            self.assertEqual(r2.status, "rejected")
            self.assertTrue(r2.errors)

            # Last good state must remain unchanged
            self.assertEqual(store.load_last_good()["canonical_sha256"], good_hash)


if __name__ == "__main__":
    unittest.main()

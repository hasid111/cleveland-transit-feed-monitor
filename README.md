# Cleveland Transit Feed Monitor

A lightweight, standard-library Python tool for **local** static GTFS ZIP validation, meaningful diff comparison, and atomic last-good state tracking.

> **Scope:** This repository operates strictly on local GTFS ZIP files and offline synthetic fixtures. It does **not** fetch feeds over the network, run scheduled jobs, or publish outputs.

## Technical Story

When tested against a one-off local download of GCRTA's static GTFS feed on December 10, 2026 (48 routes, 5,552 stops, 21,116 scheduled trips, and 1,360,239 `stop_times.txt` rows), the feed exceeded the initial per-table in-memory limit. Rather than loading every stop-time row into RAM or adding external dependencies, the monitor streams `stop_times.txt` directly from the ZIP archive into a temporary SQLite database to check duplicate `(trip_id, stop_sequence)` keys and compute a row- and column-order-independent SHA-256 digest using only the Python standard library. See [Real-feed validation: December 10, 2026](#real-feed-validation-december-10-2026) below for the verified check summary.

## Features

- **Bounded in-memory ZIP reading** (`transit_monitor/zip_reader.py`): Reads monitored GTFS CSV tables (`agency.txt`, `routes.txt`, `stops.txt`, `trips.txt`, `stop_times.txt`, `calendar.txt`, `calendar_dates.txt`) directly from ZIP archives without extracting files to disk, enforcing byte and row limits and handling UTF-8 BOMs.
- **Structural & referential validation** (`transit_monitor/gtfs.py`): Verifies required tables, columns, primary keys, foreign-key references (`routes`, `stops`, `trips`, `stop_times`, service calendars), coordinate bounds, and whether upcoming scheduled service exists on or after `--as-of`.
- **Canonical comparison & state preservation** (`transit_monitor/compare.py`): Computes a canonical SHA-256 digest independent of ZIP metadata, compression, file order, column order, or row order, reports meaningful route/stop/scheduled-trip diffs, and preserves the last known good state atomically when an invalid snapshot is rejected.
- **Offline synthetic demo** (`transit_monitor/fixtures.py`, `transit_monitor/cli.py`): Demonstrates baseline ingestion, repackaged (unchanged) detection, meaningful change detection, and malformed-feed rejection without any external files or network access.

## Quickstart

Requires Python 3.10+ (standard library only, no third-party dependencies).

### Run the offline synthetic demo

```bash
python3 -m transit_monitor demo --as-of 2026-12-11
```

This runs four in-memory synthetic scenarios:
1. **Baseline** — validates and records an initial synthetic feed.
2. **Repackaged** — ingests the same table data with different ZIP compression, timestamps, member order, column order, and row order; confirms no meaningful changes.
3. **Meaningful change** — adds a stop and a scheduled trip; reports the exact diff.
4. **Rejected** — ingests a malformed feed with a broken route reference; rejects it and preserves the last-good state.

### Validate a local GTFS ZIP

```bash
python3 -m transit_monitor validate path/to/gtfs.zip --as-of 2026-12-11
```

Exits `0` and prints `VALID` (plus any upcoming-service warnings) on success, or exits non-zero and prints `INVALID` with validation errors to `stderr`.

### Compare two local GTFS ZIPs

```bash
python3 -m transit_monitor compare path/to/old.zip path/to/new.zip --as-of 2026-12-11
```

Reports `No meaningful changes` when the monitored tables match, or lists added/removed/modified routes and stops and changes in trip counts. Trip counts are rows in `trips.txt` across the feed, not daily departure counts or evidence that a trip ran. This is a targeted check, not a complete GTFS validator; optional tables outside the monitored set are not compared.

### Run the test suite

```bash
python3 -m unittest discover -s tests -v
```

## Real-feed validation: December 10, 2026

The monitor downloaded no data itself. A one-off download from the [official static GTFS endpoint](https://www.riderta.com/sites/default/files/gtfs/latest/google_transit.zip) was validated locally, using December 10, 2026 (Cleveland time) as the reference date. Schedule data provided by the **Greater Cleveland Regional Transit Authority (GCRTA)**. This independent project is not affiliated with or endorsed by GCRTA.

| Check | Result |
| --- | --- |
| Targeted validation | Passed; no upcoming-service warning |
| Routes | 48 |
| Stops | 5,552 |
| Scheduled trip records | 21,116 |
| Stop-time records | 1,360,239 |
| Upcoming service in snapshot | December 10, 2026 through March 13, 2027 |
| Download SHA-256 | `a973fff0a740af63b3980d575843964c8a9811efd224b3ecb4e4b3b4761a0ed5` |

The real feed exceeded the initial per-table limit. The validator now streams `stop_times.txt` and uses a temporary SQLite database to check duplicate keys and compute a row-order-independent digest, without retaining every parsed stop-time row in memory. The download is not bundled. A later download from the same link may be a different feed release.

## GCRTA Data License, Attribution, and Limits

- **No bundled GCRTA data:** This repository does **not** include, mirror, or redistribute Greater Cleveland Regional Transit Authority (GCRTA) GTFS files. All built-in demo and test fixtures are synthetic.
- **Obtain feeds directly from GCRTA:** Review the [GCRTA Developer License Agreement](https://www.riderta.com/developers#panel-2) before use. The [official static GTFS archive](https://www.riderta.com/sites/default/files/gtfs/latest/google_transit.zip) is linked from the agency’s developer page.
- **Attribution:** Any derivative work, display, or report based on GCRTA transit data must credit the **Greater Cleveland Regional Transit Authority (GCRTA)** as the data source and must not imply GCRTA sponsorship, endorsement, or official status.
- **License limits & disclaimers:**
  - GCRTA transit data is provided by GCRTA **"as is"** without warranty of accuracy, completeness, or uninterrupted availability.
  - Do not redistribute, sublicense, or republish raw GCRTA feeds except as expressly permitted by GCRTA's license terms.
  - This tool intentionally omits automated fetching, polling, scheduling, and publishing so users remain in direct control of how and when they acquire and handle transit data.

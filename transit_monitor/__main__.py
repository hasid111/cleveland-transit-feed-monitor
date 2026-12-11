"""Module entrypoint for `python -m transit_monitor`."""

from __future__ import annotations

from transit_monitor.cli import main

if __name__ == "__main__":
    raise SystemExit(main())

"""Bounded in-memory GTFS ZIP reader that never extracts archive members to disk."""

from __future__ import annotations

from contextlib import contextmanager
import csv
import io
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Iterator
import zipfile

MONITORED_TABLES: frozenset[str] = frozenset(
    {
        "agency.txt",
        "routes.txt",
        "stops.txt",
        "trips.txt",
        "stop_times.txt",
        "calendar.txt",
        "calendar_dates.txt",
    }
)


class ZipFormatError(ValueError):
    """Raised when a ZIP archive or its CSV tables are malformed."""


class ZipLimitError(ValueError):
    """Raised when a ZIP archive exceeds configured byte or row bounds."""


@dataclass(frozen=True)
class ZipBounds:
    """Resource bounds enforced while reading GTFS ZIP members."""

    max_total_bytes: int = 128 * 1024 * 1024
    max_member_bytes: int = 96 * 1024 * 1024
    max_rows_per_table: int = 2_000_000
    max_total_rows: int = 2_500_000


@dataclass(frozen=True)
class TableData:
    """Parsed CSV table from a GTFS ZIP member."""

    name: str
    columns: tuple[str, ...]
    rows: tuple[dict[str, str], ...]


class _BoundedZipStream(io.BufferedIOBase):
    """Streaming byte-counting wrapper around a ZipExtFile enforcing byte limits."""

    def __init__(
        self,
        raw: BinaryIO,
        *,
        member_name: str,
        max_member_bytes: int,
        remaining_total_bytes: int,
    ) -> None:
        self._raw = raw
        self._member_name = member_name
        self._max_member_bytes = max_member_bytes
        self._remaining_total_bytes = remaining_total_bytes
        self.bytes_read = 0

    def readable(self) -> bool:
        return True

    def _account(self, data: bytes) -> bytes:
        self.bytes_read += len(data)
        if self.bytes_read > self._max_member_bytes:
            raise ZipLimitError(
                f"Member '{self._member_name}' exceeded member limit {self._max_member_bytes} bytes while reading."
            )
        if self.bytes_read > self._remaining_total_bytes:
            raise ZipLimitError(
                f"Member '{self._member_name}' exceeded total uncompressed byte limit while reading."
            )
        return data

    def read(self, size: int | None = -1) -> bytes:
        if size is None or size < 0:
            chunks: list[bytes] = []
            while True:
                chunk = self._raw.read(64 * 1024)
                if not chunk:
                    break
                chunks.append(self._account(chunk))
            return b"".join(chunks)
        data = self._raw.read(size)
        return self._account(data)

    def read1(self, size: int = -1) -> bytes:
        if size < 0:
            size = 64 * 1024
        read1_fn = getattr(self._raw, "read1", None)
        data = read1_fn(size) if read1_fn is not None else self._raw.read(size)
        return self._account(data)

    def close(self) -> None:
        try:
            self._raw.close()
        finally:
            super().close()


@dataclass
class StreamedZipArchive:
    """In-memory tables plus deferred handle for streaming large members (e.g., stop_times.txt)."""

    zf: zipfile.ZipFile
    tables: dict[str, TableData]
    deferred_members: dict[str, zipfile.ZipInfo]
    bounds: ZipBounds
    total_bytes: int
    total_rows: int

    @contextmanager
    def stream_table(
        self, name: str
    ) -> Iterator[tuple[tuple[str, ...], Iterator[tuple[str, ...]]]]:
        """Stream a deferred CSV table header and stripped, padded row tuples with bounded memory."""
        info = self.deferred_members[name]
        remaining_total_bytes = self.bounds.max_total_bytes - self.total_bytes
        if info.file_size > self.bounds.max_member_bytes:
            raise ZipLimitError(
                f"Member '{info.filename}' declares {info.file_size} uncompressed bytes, "
                f"exceeding member limit {self.bounds.max_member_bytes}."
            )
        if info.file_size > remaining_total_bytes:
            raise ZipLimitError(
                f"Member '{info.filename}' exceeds total uncompressed byte limit."
            )

        raw_stream = self.zf.open(info, "r")
        bounded = _BoundedZipStream(
            raw_stream,
            member_name=info.filename,
            max_member_bytes=self.bounds.max_member_bytes,
            remaining_total_bytes=remaining_total_bytes,
        )
        text_stream = io.TextIOWrapper(bounded, encoding="utf-8-sig", newline="")
        try:
            reader = csv.reader(text_stream)
            try:
                header_raw = next(reader)
            except UnicodeDecodeError as exc:
                raise ZipFormatError(f"Member '{name}' is not valid UTF-8: {exc}") from exc
            except StopIteration as exc:
                raise ZipFormatError(f"Table '{name}' is empty (missing header row).") from exc

            columns = tuple(col.strip() for col in header_raw)
            if not columns or any(not col for col in columns):
                raise ZipFormatError(f"Table '{name}' has an empty or malformed header.")
            if len(set(columns)) != len(columns):
                raise ZipFormatError(f"Table '{name}' contains duplicate column names.")

            num_cols = len(columns)

            def _row_iter() -> Iterator[tuple[str, ...]]:
                table_rows = 0
                try:
                    for row in reader:
                        if not row or all(not cell.strip() for cell in row):
                            continue
                        row_len = len(row)
                        if row_len > num_cols:
                            raise ZipFormatError(
                                f"Table '{name}' has a row with {row_len} fields (expected at most {num_cols})."
                            )
                        if table_rows >= self.bounds.max_rows_per_table:
                            raise ZipLimitError(
                                f"Table '{name}' exceeded max_rows_per_table ({self.bounds.max_rows_per_table})."
                            )
                        if self.total_rows >= self.bounds.max_total_rows:
                            raise ZipLimitError(
                                f"Feed exceeded max_total_rows ({self.bounds.max_total_rows})."
                            )
                        if row_len < num_cols:
                            stripped = tuple(cell.strip() for cell in row) + ("",) * (num_cols - row_len)
                        else:
                            stripped = tuple(cell.strip() for cell in row)
                        table_rows += 1
                        self.total_rows += 1
                        yield stripped
                except UnicodeDecodeError as exc:
                    raise ZipFormatError(f"Member '{name}' is not valid UTF-8: {exc}") from exc

            yield columns, _row_iter()
        finally:
            self.total_bytes += bounded.bytes_read
            text_stream.close()


@contextmanager
def open_gtfs_zip_streamed(
    source: str | Path | BinaryIO,
    *,
    bounds: ZipBounds = ZipBounds(),
    tables_to_read: frozenset[str] = MONITORED_TABLES,
    streamed_tables: frozenset[str] = frozenset({"stop_times.txt"}),
) -> Iterator[StreamedZipArchive]:
    """Open a GTFS ZIP, loading small tables in memory and deferring large tables for streaming."""
    try:
        zf_ctx = zipfile.ZipFile(source, "r")
    except (zipfile.BadZipFile, OSError) as exc:
        raise ZipFormatError(f"Unable to open ZIP archive: {exc}") from exc

    tables: dict[str, TableData] = {}
    deferred: dict[str, zipfile.ZipInfo] = {}
    total_bytes = 0
    total_rows = 0

    with zf_ctx as zf:
        for info in zf.infolist():
            name = info.filename
            if name.startswith("/") or ".." in Path(name).parts:
                raise ZipFormatError(f"Unsafe ZIP member path: '{name}'.")
            if info.is_dir():
                continue
            if name not in tables_to_read:
                continue
            if name in tables or name in deferred:
                raise ZipFormatError(f"Duplicate ZIP member: '{name}'.")

            if name in streamed_tables:
                if info.file_size > bounds.max_member_bytes:
                    raise ZipLimitError(
                        f"Member '{info.filename}' declares {info.file_size} uncompressed bytes, "
                        f"exceeding member limit {bounds.max_member_bytes}."
                    )
                deferred[name] = info
                continue

            raw = _read_member_bounded(
                zf,
                info,
                max_member_bytes=bounds.max_member_bytes,
                remaining_total_bytes=bounds.max_total_bytes - total_bytes,
            )
            total_bytes += len(raw)

            try:
                text = raw.decode("utf-8-sig")
            except UnicodeDecodeError as exc:
                raise ZipFormatError(f"Member '{name}' is not valid UTF-8: {exc}") from exc

            reader = csv.reader(io.StringIO(text, newline=""))
            try:
                header_raw = next(reader)
            except StopIteration as exc:
                raise ZipFormatError(f"Table '{name}' is empty (missing header row).") from exc

            columns = tuple(col.strip() for col in header_raw)
            if not columns or any(not col for col in columns):
                raise ZipFormatError(f"Table '{name}' has an empty or malformed header.")
            if len(set(columns)) != len(columns):
                raise ZipFormatError(f"Table '{name}' contains duplicate column names.")

            parsed_rows: list[dict[str, str]] = []
            for row in reader:
                if not row or all(not cell.strip() for cell in row):
                    continue
                if len(row) > len(columns):
                    raise ZipFormatError(
                        f"Table '{name}' has a row with {len(row)} fields (expected at most {len(columns)})."
                    )
                if len(parsed_rows) >= bounds.max_rows_per_table:
                    raise ZipLimitError(
                        f"Table '{name}' exceeded max_rows_per_table ({bounds.max_rows_per_table})."
                    )
                if total_rows >= bounds.max_total_rows:
                    raise ZipLimitError(
                        f"Feed exceeded max_total_rows ({bounds.max_total_rows})."
                    )
                padded = row + [""] * (len(columns) - len(row))
                parsed_rows.append(
                    {col: val.strip() for col, val in zip(columns, padded)}
                )
                total_rows += 1

            tables[name] = TableData(
                name=name,
                columns=columns,
                rows=tuple(parsed_rows),
            )

        # Fail fast if declared sizes of deferred members exceed remaining total bytes
        declared_deferred_bytes = sum(info.file_size for info in deferred.values())
        if total_bytes + declared_deferred_bytes > bounds.max_total_bytes:
            first_deferred = next(iter(deferred.values()))
            raise ZipLimitError(
                f"Member '{first_deferred.filename}' exceeds total uncompressed byte limit."
            )

        yield StreamedZipArchive(
            zf=zf,
            tables=tables,
            deferred_members=deferred,
            bounds=bounds,
            total_bytes=total_bytes,
            total_rows=total_rows,
        )


def _read_member_bounded(
    zf: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    *,
    max_member_bytes: int,
    remaining_total_bytes: int,
) -> bytes:
    if info.file_size > max_member_bytes:
        raise ZipLimitError(
            f"Member '{info.filename}' declares {info.file_size} uncompressed bytes, "
            f"exceeding member limit {max_member_bytes}."
        )
    if info.file_size > remaining_total_bytes:
        raise ZipLimitError(
            f"Member '{info.filename}' exceeds total uncompressed byte limit."
        )

    chunks: list[bytes] = []
    read_bytes = 0
    chunk_size = 64 * 1024
    with zf.open(info, "r") as stream:
        while True:
            chunk = stream.read(chunk_size)
            if not chunk:
                break
            read_bytes += len(chunk)
            if read_bytes > max_member_bytes:
                raise ZipLimitError(
                    f"Member '{info.filename}' exceeded member limit {max_member_bytes} bytes while reading."
                )
            if read_bytes > remaining_total_bytes:
                raise ZipLimitError(
                    f"Member '{info.filename}' exceeded total uncompressed byte limit while reading."
                )
            chunks.append(chunk)
    return b"".join(chunks)


def read_gtfs_zip(
    source: str | Path | BinaryIO,
    *,
    bounds: ZipBounds = ZipBounds(),
    tables_to_read: frozenset[str] = MONITORED_TABLES,
) -> dict[str, TableData]:
    """Read GTFS CSV tables directly from a ZIP archive without extracting to disk."""
    try:
        zf_ctx = zipfile.ZipFile(source, "r")
    except (zipfile.BadZipFile, OSError) as exc:
        raise ZipFormatError(f"Unable to open ZIP archive: {exc}") from exc

    tables: dict[str, TableData] = {}
    total_bytes = 0
    total_rows = 0

    with zf_ctx as zf:
        for info in zf.infolist():
            name = info.filename
            if name.startswith("/") or ".." in Path(name).parts:
                raise ZipFormatError(f"Unsafe ZIP member path: '{name}'.")
            if info.is_dir():
                continue
            if name not in tables_to_read:
                continue
            if name in tables:
                raise ZipFormatError(f"Duplicate ZIP member: '{name}'.")

            raw = _read_member_bounded(
                zf,
                info,
                max_member_bytes=bounds.max_member_bytes,
                remaining_total_bytes=bounds.max_total_bytes - total_bytes,
            )
            total_bytes += len(raw)

            try:
                text = raw.decode("utf-8-sig")
            except UnicodeDecodeError as exc:
                raise ZipFormatError(f"Member '{name}' is not valid UTF-8: {exc}") from exc

            reader = csv.reader(io.StringIO(text, newline=""))
            try:
                header_raw = next(reader)
            except StopIteration as exc:
                raise ZipFormatError(f"Table '{name}' is empty (missing header row).") from exc

            columns = tuple(col.strip() for col in header_raw)
            if not columns or any(not col for col in columns):
                raise ZipFormatError(f"Table '{name}' has an empty or malformed header.")
            if len(set(columns)) != len(columns):
                raise ZipFormatError(f"Table '{name}' contains duplicate column names.")

            parsed_rows: list[dict[str, str]] = []
            for row in reader:
                if not row or all(not cell.strip() for cell in row):
                    continue
                if len(row) > len(columns):
                    raise ZipFormatError(
                        f"Table '{name}' has a row with {len(row)} fields (expected at most {len(columns)})."
                    )
                if len(parsed_rows) >= bounds.max_rows_per_table:
                    raise ZipLimitError(
                        f"Table '{name}' exceeded max_rows_per_table ({bounds.max_rows_per_table})."
                    )
                if total_rows >= bounds.max_total_rows:
                    raise ZipLimitError(
                        f"Feed exceeded max_total_rows ({bounds.max_total_rows})."
                    )
                padded = row + [""] * (len(columns) - len(row))
                parsed_rows.append(
                    {col: val.strip() for col, val in zip(columns, padded)}
                )
                total_rows += 1

            tables[name] = TableData(
                name=name,
                columns=columns,
                rows=tuple(parsed_rows),
            )

    return tables

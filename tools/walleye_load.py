"""Write rows into a Walleye table, in requests the node will accept.

Nothing here knows about any one source. A caller describes a table once, with
an Arrow schema and the column that identifies a row, and hands over plain
dicts. They are converted to that schema, cut into inserts that stay under the
node's insert size limit, and sent through the stock LanceDB client.

Because the key column is marked as the table's primary key, sending the same
row twice stores it once. A load can therefore be interrupted and rerun from
anywhere without producing duplicates.

    sink = TableSink.connect("flow_alerts", schema, key="id")
    sink.write(rows)
"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Iterable

import lancedb
import pyarrow as pa

PK_METADATA_KEY = b"lance-schema:unenforced-primary-key"
# The node accepts inserts up to 512 MiB. Larger inserts mean fewer round
# trips and fewer durable log writes; 64 MiB keeps each one quick to retry.
MAX_INSERT_BYTES = int(os.environ.get("WALLEYE_INSERT_MB", "64")) * 1024 * 1024
MAX_ATTEMPTS = 6


def keyed(schema: pa.Schema, key: str) -> pa.Schema:
    """The same schema with `key` marked as the table's primary key."""
    fields = []
    for f in schema:
        if f.name == key:
            # Lance hashes keys of these types only. The node accepts a table
            # keyed on anything else and then fails every read of it.
            t = f.type
            if not (pa.types.is_integer(t) or pa.types.is_boolean(t) or pa.types.is_string(t)
                    or pa.types.is_large_string(t) or pa.types.is_binary(t) or pa.types.is_large_binary(t)):
                raise ValueError(f"key {key!r} is {t}; a key must be an integer, boolean, string or binary")
            f = f.with_nullable(False).with_metadata({PK_METADATA_KEY: b"true"})
        fields.append(f)
    if key not in schema.names:
        raise ValueError(f"key {key!r} is not a column of the schema")
    return pa.schema(fields, metadata=schema.metadata)


def connect(url: str | None = None, token: str | None = None):
    return lancedb.connect(
        "db://walleye",
        api_key=token or os.environ["WALLEYE_TOKEN"],
        host_override=url or os.environ.get("WALLEYE_URL", "http://127.0.0.1:8080"),
        region="local",
    )


@dataclass
class TableSink:
    name: str
    schema: pa.Schema
    table: Any
    rows_written: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock)

    @classmethod
    def connect(cls, name: str, schema: pa.Schema, key: str, db=None) -> "TableSink":
        db = db or connect()
        schema = keyed(schema, key)
        if name in db.list_tables().tables:
            table = db.open_table(name)
        else:
            table = db.create_table(name, schema=schema)
        return cls(name=name, schema=schema, table=table)

    def to_batch(self, rows: list[dict[str, Any]]) -> pa.RecordBatch:
        """Rows as a batch of exactly this table's schema.

        Fields a row lacks are null; fields the schema lacks are dropped, so a
        provider adding a field never breaks a load. Each value is converted
        to its column's type, so numbers sent as text, ISO timestamps and
        epoch milliseconds all land typed.
        """
        columns = {
            f.name: [coerce(row.get(f.name), f.type) for row in rows] for f in self.schema
        }
        return pa.RecordBatch.from_pydict(columns, schema=self.schema)

    def write(self, rows: Iterable[dict[str, Any]]) -> int:
        rows = list(rows)
        if not rows:
            return 0
        batch = self.to_batch(rows)
        sent = 0
        for piece in _split(batch):
            self._add(piece)
            sent += piece.num_rows
        with self._lock:
            self.rows_written += sent
        return sent

    def write_batch(self, batch: pa.RecordBatch | pa.Table) -> int:
        """Write Arrow data that already has this table's columns.

        This is the path for large sources: columns are cast as a whole, with
        no per-row Python, and columns the table lacks are dropped.
        """
        table = batch if isinstance(batch, pa.Table) else pa.Table.from_batches([batch])
        columns = []
        for f in self.schema:
            if f.name in table.column_names:
                columns.append(table.column(f.name).cast(f.type))
            else:
                columns.append(pa.nulls(table.num_rows, f.type))
        table = pa.Table.from_arrays(columns, schema=self.schema)
        sent = 0
        for piece in table.to_batches():
            for part in _split(piece):
                self._add(part)
                sent += part.num_rows
        with self._lock:
            self.rows_written += sent
        return sent

    def _add(self, batch: pa.RecordBatch) -> None:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                self.table.add(pa.Table.from_batches([batch]))
                return
            except Exception as error:  # the client raises plain exceptions
                text = str(error)
                too_big = "413" in text or "too large" in text.lower()
                if too_big and batch.num_rows > 1:
                    half = batch.num_rows // 2
                    self._add(batch.slice(0, half))
                    self._add(batch.slice(half))
                    return
                if attempt == MAX_ATTEMPTS:
                    raise
                time.sleep(min(2**attempt, 60))


def coerce(value: Any, kind: pa.DataType) -> Any:
    """`value` as a Python value Arrow will accept for `kind`, or None."""
    if value is None or value == "":
        return None
    if pa.types.is_floating(kind):
        return float(value)
    if pa.types.is_integer(kind):
        return int(value) if not isinstance(value, str) else int(float(value))
    if pa.types.is_boolean(kind):
        if isinstance(value, str):
            return value.strip().lower() in ("true", "t", "1", "yes", "y")
        return bool(value)
    if pa.types.is_timestamp(kind):
        if isinstance(value, (int, float)):
            # Epoch numbers are read in the column's own unit.
            scale = {"s": 1, "ms": 1e3, "us": 1e6, "ns": 1e9}[kind.unit]
            return datetime.fromtimestamp(value / scale, tz=timezone.utc)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        return value
    if pa.types.is_date(kind):
        return date.fromisoformat(value[:10]) if isinstance(value, str) else value
    if pa.types.is_string(kind) or pa.types.is_large_string(kind):
        return value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    return value


def _split(batch: pa.RecordBatch) -> Iterable[pa.RecordBatch]:
    """Slices of `batch` whose buffers stay under MAX_INSERT_BYTES."""
    if batch.num_rows == 0:
        return
    per_row = max(1, batch.nbytes // batch.num_rows)
    step = max(1, MAX_INSERT_BYTES // per_row)
    for start in range(0, batch.num_rows, step):
        yield batch.slice(start, step)

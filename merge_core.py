"""Storage-agnostic merge / dedup / parquet helpers.

These functions are pure (no Google Drive, no B2, no network). They were
originally developed inside drive_sync.py and are now shared by the B2 sync
(b2_sync.py) and the offline rollup tools (local_yearly_append.py,
append_to_yearly.py). Keeping them here means the working pipeline does not
depend on the retired Google Drive modules.

What lives here:
  * SyncItem                      — the (local file -> target name) mapping
  * _sql_literal / _sql_ident     — DuckDB SQL quoting (Windows-safe paths)
  * _PARQUET_WRITE_OPTIONS        — tight parquet layout (zstd 19, 1M groups)
  * parquet_row_count / _columns / _date_count
  * read_frame / write_frame
  * merge_parquet_with_duckdb     — schema-aware, sorted, refuse-to-shrink
  * merge_and_dedup               — CSV merge, spot schema conform
  * conform_spot_to_existing / _spot_dedup_keys
  * sidecar_name / parse_sidecar / dump_sidecar
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)


class MergeError(RuntimeError):
    """A merge/append safety check failed (e.g. would lose or duplicate rows)."""


# ============================================================
# WORK ITEM
# ============================================================

class SyncItem:
    """One (local per-day file) -> (per-year/monthly target) mapping."""

    def __init__(self, kind, fmt, folder_key, local_path, drive_name, dedup_keys):
        self.kind = kind              # options / futures / spot
        self.fmt = fmt                # "parquet" or "csv"
        self.folder_key = folder_key  # storage prefix/folder key
        self.local_path = Path(local_path)
        self.drive_name = drive_name  # target file/object name
        self.dedup_keys = dedup_keys


# ============================================================
# FRAME IO
# ============================================================

def read_frame(path: Path, fmt: str) -> pd.DataFrame:
    """Read a local parquet/csv into a DataFrame."""
    if fmt == "parquet":
        return pd.read_parquet(path, engine="pyarrow")
    return pd.read_csv(path)


def write_frame(df: pd.DataFrame, path: Path, fmt: str):
    """Write a DataFrame to parquet/csv.

    Parquet uses the same tight layout as the DuckDB merge path
    (see _PARQUET_WRITE_OPTIONS): a high zstd level and large row groups,
    so repetitive columns stay well dictionary-compressed and the file
    does not balloon.
    """
    if fmt == "parquet":
        df.to_parquet(
            path,
            engine="pyarrow",
            index=False,
            compression="zstd",
            compression_level=19,
            row_group_size=1_000_000,
        )
    else:
        df.to_csv(path, index=False)


# Parquet write options for merged files. DuckDB's default COPY uses zstd at
# a low level and small row groups (~122K rows). For repetitive options data
# small row groups fragment dictionary encoding and roughly DOUBLE the file.
# Measured on 3M options-shaped rows: default = 100%, zstd 19 = 78%,
# zstd 19 + 1M-row groups = ~39%. The large row group is the dominant factor.
_PARQUET_WRITE_OPTIONS = (
    "(format parquet, compression zstd, compression_level 19, "
    "row_group_size 1000000)"
)


# ============================================================
# DUCKDB SQL HELPERS
# ============================================================

def _sql_literal(value: Path | str) -> str:
    """Return a single-quoted SQL literal for DuckDB.

    Paths are normalized to forward slashes. On Windows str(Path) yields
    backslash separators, and DuckDB interprets backslash escape sequences
    inside a single-quoted string literal, which mangles the path and makes
    read_parquet() fail. as_posix() sidesteps that; DuckDB accepts forward
    slashes on every platform, including Windows drive paths (C:/Users/...).
    """
    if isinstance(value, Path):
        value = value.as_posix()
    else:
        value = str(value).replace("\\", "/")
    return "'" + value.replace("'", "''") + "'"


def _sql_ident(value: str) -> str:
    """Return a double-quoted SQL identifier for DuckDB."""
    return '"' + value.replace('"', '""') + '"'


def parquet_row_count(path: Path) -> int:
    """Count parquet rows without loading the file into pandas."""
    query = f"select count(*) from read_parquet({_sql_literal(path)})"
    with duckdb.connect() as con:
        return con.execute(query).fetchone()[0]


def parquet_columns(path: Path) -> list[str]:
    """Read parquet column names through DuckDB metadata."""
    query = f"describe select * from read_parquet({_sql_literal(path)})"
    with duckdb.connect() as con:
        rows = con.execute(query).fetchall()
    return [row[0] for row in rows]


def parquet_date_count(path: Path, date_iso: str) -> int:
    """Count rows for a trading date without loading parquet into pandas."""
    columns = parquet_columns(path)
    if "Date" in columns:
        predicate = f"{_sql_ident('Date')} = cast({_sql_literal(date_iso)} as date)"
    elif "timestamp" in columns:
        predicate = (
            f"cast({_sql_ident('timestamp')} as date) = "
            f"cast({_sql_literal(date_iso)} as date)"
        )
    else:
        return 0

    query = (
        f"select count(*) from read_parquet({_sql_literal(path)}) "
        f"where {predicate}"
    )
    with duckdb.connect() as con:
        return con.execute(query).fetchone()[0]


# ============================================================
# PARQUET MERGE (schema-aware, sorted, refuse-to-shrink)
# ============================================================

def merge_parquet_with_duckdb(existing_path: Path | None, new_day_path: Path,
                              output_path: Path, dedup_keys) -> dict:
    """Merge parquet files with DuckDB and write a deduplicated parquet.

    Existing rows win over new rows on key collisions. DuckDB scans the
    parquet inputs directly, avoiding large pandas copies.
    """
    before = 0 if existing_path is None else parquet_row_count(existing_path)
    new_rows = parquet_row_count(new_day_path)
    if new_rows == 0:
        return {"before": before, "after": before, "added": 0, "empty": True}

    # The existing file is the source of truth for the schema. DuckDB's
    # UNION ALL matches columns BY POSITION, so a raw daily file unioned onto
    # a differently-shaped existing file either errors or misaligns columns
    # (breaking name-based dedup and doubling the file). We union by an
    # explicit, name-matched column list: every existing column, in order.
    # Daily-only columns are dropped; existing-only columns get NULL.
    new_day_columns = parquet_columns(new_day_path)
    if existing_path is None:
        columns = new_day_columns
    else:
        columns = parquet_columns(existing_path)

    keys = [key for key in dedup_keys if key in columns] or columns
    partition_by = ", ".join(_sql_ident(key) for key in keys)
    # Order output by the natural keys before writing: the row_number()
    # window ops emit rows in a SHUFFLED order, and parquet compression
    # depends on similar values being adjacent — without this the file
    # balloons ~6x for the same data (measured).
    order_by = ", ".join(_sql_ident(key) for key in keys)

    def _projected_select(path: Path, source_order: int, available) -> str:
        """SELECT projecting `columns` by name from `path` (NULL if absent)."""
        projected = []
        for col in columns:
            if col in available:
                projected.append(_sql_ident(col))
            else:
                projected.append(f"NULL as {_sql_ident(col)}")
        cols_sql = ", ".join(projected)
        return (
            f"select {source_order} as _source_order, "
            f"row_number() over () as _row_order, {cols_sql} "
            f"from read_parquet({_sql_literal(path)})"
        )

    new_sql = _projected_select(new_day_path, 1, new_day_columns)
    if existing_path is None:
        source_sql = new_sql
    else:
        existing_sql = _projected_select(existing_path, 0, set(columns))
        source_sql = f"{existing_sql} union all by name {new_sql}"

    query = f"""
        copy (
            with source as (
                {source_sql}
            ),
            ranked as (
                select
                    * exclude (_source_order, _row_order),
                    row_number() over (
                        partition by {partition_by}
                        order by _source_order, _row_order
                    ) as _dedup_rank
                from source
            )
            select * exclude (_dedup_rank)
            from ranked
            where _dedup_rank = 1
            order by {order_by}
        )
        to {_sql_literal(output_path)}
        {_PARQUET_WRITE_OPTIONS}
    """
    with duckdb.connect() as con:
        con.execute(query)

    after = parquet_row_count(output_path)
    if after > before + new_rows:
        raise MergeError(
            f"DuckDB merge produced too many rows: before={before}, "
            f"new={new_rows}, after={after}"
        )
    # Existing rows win on collisions, so the merged file must never be
    # smaller than what we started with.
    if after < before:
        raise MergeError(
            f"DuckDB merge lost rows: before={before}, new={new_rows}, "
            f"after={after}. Refusing to write a smaller file."
        )
    return {"before": before, "after": after, "added": after - before,
            "empty": False, "new_rows": new_rows}


# ============================================================
# CSV MERGE (spot) — schema conform + dedup
# ============================================================

def conform_spot_to_existing(existing: pd.DataFrame,
                             new_day: pd.DataFrame) -> pd.DataFrame:
    """Reshape a per-day spot frame to match the historical file's schema.

    The collector writes spot as: timestamp, Open, High, Low, Close, Volume.
    A historical file may instead use a Date (and possibly Time) column. A
    naive concat of the two schemas produces a frame carrying BOTH columns,
    each half full of NaN — misaligning columns and breaking dedup. We
    rebuild the new rows using EXACTLY the existing columns, deriving
    Date/Time/timestamp from the per-day `timestamp`.
    """
    existing_cols = list(existing.columns)

    if "timestamp" in existing_cols:
        return new_day.reindex(columns=existing_cols)

    ts = pd.to_datetime(new_day["timestamp"], errors="coerce")
    out = pd.DataFrame(index=new_day.index)

    for col in existing_cols:
        low = col.lower()
        if low == "date":
            non_null = existing[col].dropna()
            sample = str(non_null.iloc[0]) if not non_null.empty else ""
            if len(sample) <= 10:  # e.g. "2026-08-26"
                out[col] = ts.dt.strftime("%Y-%m-%d")
            else:
                out[col] = ts.dt.strftime("%Y-%m-%d %H:%M:%S")
        elif low == "time":
            out[col] = ts.dt.strftime("%H:%M:%S")
        elif low in ("timestamp", "datetime"):
            out[col] = ts.dt.strftime("%Y-%m-%d %H:%M:%S")
        elif col in new_day.columns:
            out[col] = new_day[col].values
        else:
            out[col] = pd.NA

    return out


def _spot_dedup_keys(columns, requested_keys):
    """Pick dedup keys that exist in the (historical) schema.

    Prefer the requested key (timestamp). Else fall back to Date+Time, then
    Date, then the whole row.
    """
    present = [k for k in requested_keys if k in columns]
    if present:
        return present
    lower = {c.lower(): c for c in columns}
    if "date" in lower and "time" in lower:
        return [lower["date"], lower["time"]]
    if "timestamp" in lower:
        return [lower["timestamp"]]
    if "date" in lower:
        return [lower["date"]]
    return []


def merge_and_dedup(existing: pd.DataFrame | None, new_day: pd.DataFrame,
                    dedup_keys) -> pd.DataFrame:
    """Concatenate new_day onto existing and drop duplicate rows.

    Existing rows win on a key collision. The new-day frame is conformed to
    the existing file's schema first, so a historical file using Date/Time
    (instead of `timestamp`) is not misaligned.
    """
    if existing is None or existing.empty:
        return new_day.reset_index(drop=True)

    if "timestamp" not in existing.columns and "timestamp" in new_day.columns:
        new_day = conform_spot_to_existing(existing, new_day)
    else:
        new_day = new_day.reindex(columns=list(existing.columns))

    combined = pd.concat([existing, new_day], ignore_index=True)

    keys = _spot_dedup_keys(combined.columns, dedup_keys)
    if keys:
        combined = combined.drop_duplicates(subset=keys, keep="first")
    else:
        combined = combined.drop_duplicates(keep="first")

    return combined.reset_index(drop=True)


# ============================================================
# SIDECAR (.dates.json) HELPERS
# ============================================================

def sidecar_name(target_name: str) -> str:
    """Sidecar file name for a target file: .<name>.dates.json."""
    return f".{target_name}.dates.json"


def parse_sidecar(text: str | None):
    """Parse sidecar JSON into a set of ISO date strings."""
    if not text:
        return set()
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        logger.warning("Sidecar JSON was unreadable — treating as empty.")
        return set()
    if isinstance(data, list):
        return {str(d) for d in data}
    return set()


def dump_sidecar(dates) -> str:
    """Serialize a set of ISO date strings to sorted sidecar JSON."""
    return json.dumps(sorted(dates))

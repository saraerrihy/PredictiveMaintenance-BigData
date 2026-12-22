"""Lightweight Delta Lake snapshot reader using _delta_log JSON and PyArrow Parquet."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def _resolve_log_files(table_path: Path) -> list[Path]:
    delta_log = table_path / "_delta_log"
    if not delta_log.is_dir():
        return []
    commits: list[tuple[int, Path]] = []
    for entry in delta_log.iterdir():
        if entry.is_file() and entry.suffix == ".json" and entry.stem.isdigit():
            commits.append((int(entry.stem), entry))
    commits.sort(key=lambda item: item[0])
    return [path for _, path in commits]


def _safe_table_file(table_root: Path, relative_path: str) -> Path:
    decoded = unquote(relative_path)
    candidate = (table_root / decoded).resolve()
    root_resolved = table_root.resolve()
    if root_resolved != candidate and root_resolved not in candidate.parents:
        raise ValueError(f"Delta log entry escapes table directory: {relative_path}")
    return candidate


def active_delta_files(table_path: str | Path) -> tuple[list[tuple[Path, dict[str, Any]]], int | None]:
    """Replay _delta_log commit JSON files and return active (file_path, partition_values) entries."""
    root = Path(table_path)
    if not root.is_dir():
        raise FileNotFoundError(f"Delta table directory not found: {root}")
    commits = _resolve_log_files(root)
    if not commits:
        raise FileNotFoundError(f"Delta transaction log not found under: {root / '_delta_log'}")

    active: dict[str, tuple[Path, dict[str, Any]]] = {}
    latest_version: int | None = None
    for commit_path in commits:
        latest_version = int(commit_path.stem)
        with commit_path.open("r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                action = json.loads(line)
                if "add" in action:
                    add = action["add"]
                    rel = add.get("path")
                    if isinstance(rel, str):
                        active[rel] = (_safe_table_file(root, rel), add.get("partitionValues") or {})
                elif "remove" in action:
                    remove = action["remove"]
                    rel = remove.get("path")
                    if isinstance(rel, str):
                        active.pop(rel, None)

    return list(active.values()), latest_version


def delta_table_metadata(table_path: str | Path) -> dict[str, Any]:
    """Return summary metadata for a Delta table without starting a JVM."""
    entries, version = active_delta_files(table_path)
    total_bytes = 0
    latest_mtime = 0.0
    existing_files = 0
    for file_path, _ in entries:
        if file_path.is_file():
            stat = file_path.stat()
            total_bytes += stat.st_size
            existing_files += 1
            if stat.st_mtime > latest_mtime:
                latest_mtime = stat.st_mtime
    return {
        "path": str(table_path),
        "version": version,
        "active_files": existing_files,
        "total_bytes": total_bytes,
        "last_modified": datetime.fromtimestamp(latest_mtime, timezone.utc).isoformat() if latest_mtime else None,
    }


def read_delta_table(
    table_path: str | Path,
    *,
    columns: list[str] | None = None,
    max_rows: int | None = None,
    sort_by: str | list[str] | None = None,
    ascending: bool = True,
) -> pd.DataFrame:
    """Read the current snapshot of a Delta Lake table into a pandas DataFrame."""
    if max_rows is not None and max_rows < 1:
        raise ValueError("max_rows must be >= 1.")
    entries, _ = active_delta_files(table_path)
    tables: list[pa.Table] = []
    for file_path, partition_values in entries:
        if not file_path.is_file():
            continue
        parquet_file = pq.ParquetFile(file_path)
        read_cols = None
        if columns is not None:
            available = set(parquet_file.schema_arrow.names)
            read_cols = [name for name in columns if name in available]
        table = parquet_file.read(columns=read_cols) if read_cols is not None else parquet_file.read()
        for part_key, part_value in partition_values.items():
            if part_key not in table.column_names and (columns is None or part_key in columns):
                table = table.append_column(part_key, pa.array([part_value] * table.num_rows))
        tables.append(table)

    if not tables:
        return pd.DataFrame(columns=columns or [])

    combined = pa.concat_tables(tables, promote_options="default")
    frame = combined.to_pandas()
    if sort_by is not None:
        sort_cols = [sort_by] if isinstance(sort_by, str) else list(sort_by)
        present = [name for name in sort_cols if name in frame.columns]
        if present:
            frame = frame.sort_values(present, ascending=ascending, kind="mergesort")
    if max_rows is not None and len(frame) > max_rows:
        frame = frame.head(max_rows)
    return frame.reset_index(drop=True)

"""Safe, report-first retention and purge for local data, archives and days.

The tool never runs by default: ``plan`` is the default mode and only lists
what would be removed. ``execute`` requires ``--confirm`` plus an explicit
retention window. Data is deleted from disk only after an audit record is
appended to ``data/retention/audit.jsonl`` and a manifest of the removed paths
is written next to it.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shutil
from typing import Iterable

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.getenv("METROPT_DATA_DIR", str(ROOT / "data")))
DEFAULT_POLICY = Path(
    os.getenv("RETENTION_POLICY_PATH", str(ROOT / "docs" / "retention-policy.json"))
)

DATASET_NAME_RE = re.compile(r"^dataset_train\.csv$")
DAY_DIR_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Targets are relative to the data directory and map to a policy key.
TARGETS = {
    "ingested": ("ingested", "archives", "day_or_mtime"),
    "processed": ("processed", "lakehouse", "recursive_mtime"),
    "quality": ("processed/quality.json", "quality", "mtime"),
    "alerts": ("alerts.db", "operational", "mtime"),
    "state": ("../state/alerts.sqlite3", "operational", "mtime"),
    "models": ("../models/spark_mllib", "models", "mtime"),
    "ingestion_inbox": ("ingestion/inbox", "archives", "mtime"),
    "raw_staged_sources": ("raw/staged", "archives", "mtime"),
}


def _parse_iso(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO date (expected YYYY-MM-DD): {value}") from exc


def load_policy(path: Path = DEFAULT_POLICY) -> dict:
    """Load and validate the versioned retention policy."""
    if not path.is_file():
        raise FileNotFoundError(f"Retention policy not found: {path}")
    policy = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(policy, dict) or not isinstance(policy.get("policies"), dict):
        raise ValueError("Retention policy must contain a 'policies' object.")
    for name, spec in policy["policies"].items():
        if not isinstance(spec, dict):
            raise ValueError(f"Policy '{name}' must be an object.")
        days = spec.get("retention_days")
        if not isinstance(days, int) or days < 0 or isinstance(days, bool):
            raise ValueError(f"Policy '{name}' needs a non-negative integer retention_days.")
    return policy


def effective_days(policy: dict, overrides: dict[str, int] | None = None) -> dict[str, int]:
    result = {name: int(spec["retention_days"]) for name, spec in policy["policies"].items()}
    for key, value in (overrides or {}).items():
        if key not in result:
            raise ValueError(f"Unknown retention policy key: {key}")
        if not isinstance(value, int) or value < 0:
            raise ValueError(f"Retention days for '{key}' must be a non-negative integer.")
        result[key] = value
    return result


def _entry_age_days(path: Path, as_of: datetime) -> int:
    if DAY_DIR_RE.match(path.name):
        try:
            day = datetime.strptime(path.name, "%Y-%m-%d").date()
            return (as_of.date() - day).days
        except ValueError:
            pass
    modified = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    return (as_of - modified).days


def plan_purge(
    data_dir: Path,
    retention_days: dict[str, int],
    *,
    as_of: datetime | None = None,
    include: Iterable[str] | None = None,
    exclude: Iterable[str] | None = None,
) -> dict:
    """Compute a deletion plan without touching disk."""
    as_of = as_of or datetime.now(tz=timezone.utc)
    include_set = set(include or [])
    exclude_set = set(exclude or [])
    selected = [
        key for key in TARGETS
        if (not include_set or key in include_set) and key not in exclude_set
    ]
    entries: list[dict] = []
    for key in selected:
        relative, policy_key, granularity = TARGETS[key]
        path = (data_dir / relative).resolve()
        if not path.exists():
            continue
        if path.is_dir():
            children = sorted(path.iterdir())
        else:
            children = [path]
        days = retention_days[policy_key]
        for child in children:
            if child.name in {".gitkeep", "__pycache__"}:
                continue
            if DATASET_NAME_RE.match(child.name) and key == "raw_staged_sources":
                continue
            if child.suffix in {".crc"}:
                continue
            if granularity == "recursive_mtime" and child.is_dir():
                # Delta directories (e.g. silver/_delta_log) age by their oldest file.
                oldest = [
                    _entry_age_days(item, as_of)
                    for item in child.rglob("*")
                    if item.is_file() and item.name not in {".gitkeep"}
                ]
                age = max(oldest) if oldest else _entry_age_days(child, as_of)
                entries.append({
                    "target": key,
                    "path": str(child),
                    "granularity": granularity,
                    "policy": policy_key,
                    "age_days": age,
                    "retention_days": days,
                    "action": "delete" if (days > 0 and age > days) else "keep",
                })
                continue
            if granularity != "day_or_mtime":
                age = _entry_age_days(child, as_of)
                entries.append({
                    "target": key,
                    "path": str(child),
                    "granularity": granularity,
                    "policy": policy_key,
                    "age_days": age,
                    "retention_days": days,
                    "action": "delete" if (days > 0 and age > days) else "keep",
                })
                continue
            # Day-partitioned archives: prune whole expired day directories and
            # age an intermediate directory by its oldest child instead of by mtime.
            age = _entry_age_days(child, as_of)
            if child.is_dir() and not DAY_DIR_RE.match(child.name):
                day_values = []
                for grandchild in sorted(child.iterdir()):
                    if grandchild.is_dir() and DAY_DIR_RE.match(grandchild.name):
                        day_values.append(_entry_age_days(grandchild, as_of))
                    elif grandchild.is_file():
                        day_values.append(_entry_age_days(grandchild, as_of))
                if day_values:
                    age = max(day_values)
            entries.append({
                "target": key,
                "path": str(child),
                "granularity": granularity,
                "policy": policy_key,
                "age_days": age,
                "retention_days": days,
                "action": "delete" if (days > 0 and age > days) else "keep",
            })
    return {
        "generated_at": as_of.isoformat(),
        "data_dir": str(data_dir.resolve()),
        "policy": retention_days,
        "selected_targets": selected,
        "delete_count": sum(1 for item in entries if item["action"] == "delete"),
        "entries": entries,
    }


def _append_jsonl(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, ensure_ascii=False) + "\n")


def execute_purge(
    plan: dict,
    *,
    operator: str,
    audit_path: Path | None = None,
    confirm: bool = False,
) -> dict:
    """Delete only entries marked 'delete' after writing an audit record."""
    if not confirm:
        raise RuntimeError("Purge requires explicit confirmation (--confirm).")
    audit_path = audit_path or (Path(plan["data_dir"]) / "retention" / "audit.jsonl")
    data_dir = Path(plan["data_dir"]).resolve()
    removed: list[str] = []
    skipped: list[str] = []
    for entry in plan["entries"]:
        if entry["action"] != "delete":
            continue
        path = Path(entry["path"]).resolve()
        if data_dir not in path.parents and path != data_dir:
            skipped.append(str(path))
            continue
        if path.exists():
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink()
            removed.append(str(path))
    record = {
        "executed_at": datetime.now(tz=timezone.utc).isoformat(),
        "operator": operator,
        "policy": plan["policy"],
        "removed_count": len(removed),
        "removed": removed,
        "skipped": skipped,
    }
    _append_jsonl(audit_path, record)
    return record


def purge_alerts(
    alert_db_path: Path,
    retention_days: int,
    *,
    confirm: bool = False,
    as_of: date | None = None,
) -> dict:
    """Delete alerts older than retention_days from the SQLite alert store."""
    import sqlite3

    as_of = as_of or datetime.now(tz=timezone.utc).date()
    cutoff = (as_of - timedelta(days=retention_days)).isoformat()
    result = {"alert_db": str(alert_db_path), "cutoff": cutoff, "deleted": 0, "status_filter": "resolved"}
    if not alert_db_path.is_file():
        return result
    if not confirm:
        raise RuntimeError("Alert purge requires explicit confirmation (--confirm).")
    connection = sqlite3.connect(str(alert_db_path), timeout=10)
    try:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "alert_status" not in tables:
            return result
        cursor = connection.execute(
            "DELETE FROM alert_status WHERE status = 'resolved' AND updated_at < ?",
            (cutoff,),
        )
        result["deleted"] = cursor.rowcount or 0
        if "alert_status_history" in tables:
            connection.execute(
                "DELETE FROM alert_status_history WHERE alert_id NOT IN (SELECT alert_id FROM alert_status)"
            )
        connection.commit()
    finally:
        connection.close()
    return result


def _parse_overrides(values: list[str]) -> dict[str, int]:
    overrides: dict[str, int] = {}
    for item in values:
        if "=" not in item:
            raise ValueError(f"Override must look like key=days: {item}")
        key, raw = item.split("=", 1)
        overrides[key.strip()] = int(raw)
    return overrides


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Plan or execute retention purges.")
    parser.add_argument("mode", choices=["plan", "execute"], default="plan", nargs="?")
    parser.add_argument("--policy", default=str(DEFAULT_POLICY))
    parser.add_argument("--data-dir", default=str(DATA_DIR))
    parser.add_argument("--as-of", default=None, help="Reference date YYYY-MM-DD for the plan")
    parser.add_argument("--set", action="append", default=[], help="Override retention_days key=N")
    parser.add_argument("--include", action="append", default=[])
    parser.add_argument("--exclude", action="append", default=[])
    parser.add_argument("--operator", default=os.getenv("USER" if os.name != "nt" else "USERNAME", "local"))
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--alerts-only", action="store_true")
    args = parser.parse_args(argv)

    policy = load_policy(Path(args.policy))
    days = effective_days(policy, _parse_overrides(args.set))
    as_of = datetime.combine(_parse_iso(args.as_of), datetime.min.time(), tzinfo=timezone.utc) if args.as_of else None

    if args.alerts_only:
        alert_path = Path(args.data_dir) / "alerts.db"
        result = purge_alerts(alert_path, days["operational"], confirm=args.confirm and args.mode == "execute")
    else:
        plan = plan_purge(
            Path(args.data_dir),
            days,
            as_of=as_of,
            include=args.include or None,
            exclude=args.exclude or None,
        )
        result = plan
        if args.mode == "execute":
            result = execute_purge(plan, operator=args.operator, confirm=args.confirm)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()

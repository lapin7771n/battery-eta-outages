import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from ua_outages.models import KYIV, now_kyiv

STALE_AFTER = timedelta(hours=1)
AGED_AFTER = timedelta(hours=2)


def _updated(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        updated = datetime.fromisoformat(value)
    except ValueError:
        return None
    return updated if updated.tzinfo is not None else None


def stale(index: dict[str, Any], now: datetime) -> str:
    """One markdown line for each operator that is failing with no good schedule for ``STALE_AFTER``,
    or whose schedule is older than ``AGED_AFTER``."""
    lines = []
    for op_id in sorted(index):
        entry = index[op_id]
        if not isinstance(entry, dict):
            continue
        updated = _updated(entry.get("updatedAt"))
        age = None if updated is None else now - updated
        failing = entry.get("ok") is False and (age is None or age > STALE_AFTER)
        if not failing and (age is None or age <= AGED_AFTER):
            continue
        when = updated.astimezone(KYIV).strftime("%Y-%m-%d %H:%M") + " Kyiv time" if updated else "never"
        source = entry.get("source")
        suffix = f" ({source})" if source else ""
        lines.append(f"- `{op_id}`: last good schedule {when}{suffix}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Print the operators whose schedule is stale.")
    parser.add_argument("index", type=Path)
    args = parser.parse_args(argv)
    result = stale(json.loads(args.index.read_text("utf-8")), now_kyiv())
    if result:
        print(result)


if __name__ == "__main__":
    main()

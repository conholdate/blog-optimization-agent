"""Per-brand optimization halts.

Halts live in config/brand_halts.json, keyed by brand:

    {
      "aspose-cloud": {
        "resume_on": "2026-12-20",
        "reason": "Content work on blog.aspose.cloud in progress"
      }
    }

A brand is halted while today's UTC date is before ``resume_on``; on that
date optimization resumes automatically. Expired entries are pruned whenever
a halt is set or cleared.

Usage:
    python brand_halts.py check --brand aspose-cloud   # exit 10 if halted, 0 if not
    python brand_halts.py set --brand aspose-cloud --days 14 --reason "..."
    python brand_halts.py set --brand aspose-cloud --days 0   # resume now
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BRANDS = (
    "aspose",
    "aspose-cloud",
    "conholdate",
    "conholdate-cloud",
    "groupdocs",
    "groupdocs-cloud",
)
DEFAULT_HALTS_FILE = Path(__file__).resolve().parent / "config" / "brand_halts.json"
MAX_HALT_DAYS = 365


def today_utc() -> date:
    return datetime.now(timezone.utc).date()


def load_halts(path: Path) -> dict:
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return {}
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError(f"{path} must contain a JSON object keyed by brand.")
    return data


def save_halts(path: Path, halts: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(halts, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def active_halt(halts: dict, brand: str, today: date) -> dict | None:
    """Return the brand's halt entry if it is still in effect, else None."""
    entry = halts.get(brand)
    if not isinstance(entry, dict) or not entry.get("resume_on"):
        return None
    resume_on = date.fromisoformat(entry["resume_on"])
    return entry if today < resume_on else None


def prune_expired(halts: dict, today: date) -> dict:
    return {brand: entry for brand, entry in halts.items() if active_halt(halts, brand, today)}


def set_halt(halts: dict, brand: str, days: int, reason: str, today: date) -> dict:
    """Halt ``brand`` for ``days`` days from today; days == 0 lifts the halt."""
    if brand not in BRANDS:
        raise ValueError(f"Unknown brand '{brand}'. Expected one of: {', '.join(BRANDS)}.")
    if days < 0 or days > MAX_HALT_DAYS:
        raise ValueError(f"Days must be between 0 and {MAX_HALT_DAYS}.")

    updated = prune_expired(halts, today)
    if days == 0:
        updated.pop(brand, None)
        return updated

    reason = reason.strip()
    if not reason:
        raise ValueError("A reason is required when halting a brand.")

    updated[brand] = {
        "resume_on": (today + timedelta(days=days)).isoformat(),
        "reason": reason,
    }
    return updated


HALTED_EXIT_CODE = 10


def _write_step_summary(text: str) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write(text + "\n")


def _cmd_check(args: argparse.Namespace) -> int:
    halts = load_halts(args.file)
    entry = active_halt(halts, args.brand, today_utc())
    if entry:
        message = (
            f"{args.brand} is halted until {entry['resume_on']} "
            f"(resumes that day). Reason: {entry.get('reason', 'n/a')}"
        )
        print(message)
        _write_step_summary(f"⏸️ **{message}**")
        return HALTED_EXIT_CODE
    print(f"{args.brand} is not halted.")
    return 0


def _cmd_set(args: argparse.Namespace) -> int:
    try:
        days = int(str(args.days).strip())
    except ValueError:
        print(f"Days must be a whole number, got '{args.days}'.", file=sys.stderr)
        return 1

    today = today_utc()
    try:
        halts = set_halt(load_halts(args.file), args.brand, days, args.reason or "", today)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    save_halts(args.file, halts)

    if days == 0:
        message = f"Halt lifted for {args.brand}; optimization resumes on the next run."
    else:
        entry = halts[args.brand]
        message = (
            f"{args.brand} halted for {days} day(s): no optimization until "
            f"{entry['resume_on']} (UTC). Reason: {entry['reason']}"
        )
    print(message)
    _write_step_summary(message)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Manage per-brand optimization halts.")
    parser.add_argument("--file", type=Path, default=DEFAULT_HALTS_FILE, help="Path to the halts JSON file.")
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("check", help="Report whether a brand is currently halted.")
    check.add_argument("--brand", required=True, choices=BRANDS)
    check.set_defaults(func=_cmd_check)

    set_cmd = sub.add_parser("set", help="Halt a brand for N days (0 lifts the halt).")
    set_cmd.add_argument("--brand", required=True, choices=BRANDS)
    set_cmd.add_argument("--days", required=True)
    set_cmd.add_argument("--reason", default="")
    set_cmd.set_defaults(func=_cmd_set)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())

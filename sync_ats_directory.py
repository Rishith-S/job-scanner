#!/usr/bin/env python3
"""Refresh the bulk ATS board directory used by the job monitor.

The monitor's hand-curated targets stay in
``entry_level_cs_job_monitor_colab.py``. This script adds the long tail:
public Greenhouse, Lever, and Ashby boards from the open
``storesignalhq/ats-job-boards`` directory.

Usage:
    python3 sync_ats_directory.py                 # top 2,000 boards by open jobs
    python3 sync_ats_directory.py --limit 5000
    python3 sync_ats_directory.py --min-jobs 5
    python3 sync_ats_directory.py --dry-run

The output (``ats_boards.json``) is committed to the repo so a scan never
depends on the directory CSV being reachable.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import urllib.request
from collections import Counter
from pathlib import Path

CSV_URL = "https://raw.githubusercontent.com/storesignalhq/ats-job-boards/main/boards.csv"
SUPPORTED_ATS = {"greenhouse", "lever", "ashby"}
HERE = Path(__file__).resolve().parent
DEFAULT_OUT = HERE / "ats_boards.json"


def fetch_csv(url: str) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": "job-monitor-ats-directory/1.0"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read().decode("utf-8", "replace")


def parse_open_jobs(value: object) -> int:
    try:
        return int(float(str(value or 0)))
    except (TypeError, ValueError):
        return 0


def load_boards(
    text: str,
    *,
    limit: int,
    min_jobs: int,
    max_jobs: int | None,
) -> list[dict]:
    reader = csv.DictReader(io.StringIO(text))
    candidates = []
    for row in reader:
        ats = (row.get("ats") or "").strip().lower()
        slug = (row.get("slug") or "").strip()
        if ats not in SUPPORTED_ATS or not slug:
            continue
        open_jobs = parse_open_jobs(row.get("open_jobs"))
        if open_jobs < min_jobs:
            continue
        if max_jobs is not None and open_jobs > max_jobs:
            continue
        company = (row.get("company_name") or slug).strip()
        candidates.append(
            {
                "company": company,
                "ats": ats,
                "slug": slug,
                "open_jobs": open_jobs,
                "board_url": (row.get("board_url") or "").strip(),
            }
        )

    # Biggest boards first; deterministic tie-break so refreshes are diffable.
    candidates.sort(key=lambda row: (-row["open_jobs"], row["ats"], row["slug"]))

    selected: list[dict] = []
    seen_boards: set[tuple[str, str]] = set()
    seen_companies: set[str] = set()
    for row in candidates:
        key = (row["ats"], row["slug"])
        company_key = row["company"].casefold()
        if key in seen_boards or company_key in seen_companies:
            continue
        seen_boards.add(key)
        seen_companies.add(company_key)
        selected.append(row)
        if len(selected) >= limit:
            break
    return selected


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv-url", default=CSV_URL)
    parser.add_argument("--csv-file", type=Path, help="use a local CSV instead of downloading")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--min-jobs", type=int, default=1)
    parser.add_argument("--max-jobs", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if args.limit <= 0:
        raise SystemExit("--limit must be positive")

    if args.csv_file:
        text = args.csv_file.read_text(encoding="utf-8")
    else:
        print(f"downloading {args.csv_url}", file=sys.stderr)
        text = fetch_csv(args.csv_url)

    boards = load_boards(
        text,
        limit=args.limit,
        min_jobs=args.min_jobs,
        max_jobs=args.max_jobs,
    )
    counts = Counter(row["ats"] for row in boards)
    print(f"selected {len(boards)} boards: {dict(sorted(counts.items()))}")
    for row in boards[:10]:
        print(f"  {row['ats']:10} {row['slug']:25} {row['open_jobs']:>6}  {row['company']}")

    if args.dry_run:
        print("dry run: not writing", file=sys.stderr)
        return 0

    args.out.write_text(json.dumps(boards, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {args.out} ({args.out.stat().st_size // 1024} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

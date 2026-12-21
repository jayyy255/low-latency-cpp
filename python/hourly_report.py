#!/usr/bin/env python3
"""
Hourly Health Report Generator for Low-Latency Trading Infrastructure.
Aggregates JSONL logs by hour bucket (YYYYMMDD_HH) and exports both
CSV (results/hourly_report.csv) and JSON (results/hourly_report.json).
"""

import argparse
import collections
import csv
import json
import pathlib
import re
import sys
from typing import Dict

from error_classifier import VALID_CATEGORIES, classify_record

HOUR_RE = re.compile(r"(\d{8}_\d{2})\.jsonl$")


def extract_hour_bucket(filename: str, record: Dict) -> str:
    m = HOUR_RE.search(filename)
    if m:
        return m.group(1)
    iso = str(record.get("timestamp_iso", ""))
    if len(iso) >= 13:
        return iso[0:4] + iso[5:7] + iso[8:10] + "_" + iso[11:13]
    return "unknown_hour"


def generate_hourly_reports(log_dir: pathlib.Path, out_csv: pathlib.Path, out_json: pathlib.Path) -> Dict:
    buckets: Dict[str, Dict] = {}

    for path in sorted(log_dir.glob("*.jsonl")):
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue

                hour = extract_hour_bucket(path.name, rec)
                if hour not in buckets:
                    buckets[hour] = {
                        "hour": hour,
                        "total_logs": 0,
                        "info_count": 0,
                        "warn_count": 0,
                        "error_count": 0,
                        "categories": collections.Counter({c: 0 for c in VALID_CATEGORIES}),
                    }

                b = buckets[hour]
                b["total_logs"] += 1
                lvl = str(rec.get("level", "INFO")).upper()
                if lvl == "INFO":
                    b["info_count"] += 1
                elif lvl == "WARN":
                    b["warn_count"] += 1
                elif lvl in ("ERROR", "FATAL"):
                    b["error_count"] += 1

                cat = classify_record(rec)
                if cat != "None":
                    b["categories"][cat] += 1

    sorted_hours = sorted(buckets.keys())
    rows = []
    for h in sorted_hours:
        b = buckets[h]
        row = {
            "hour": h,
            "total_logs": b["total_logs"],
            "info_count": b["info_count"],
            "warn_count": b["warn_count"],
            "error_count": b["error_count"],
        }
        for c in sorted(VALID_CATEGORIES):
            row[f"cat_{c}"] = b["categories"][c]
        rows.append(row)

    out_csv.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["hour", "total_logs", "info_count", "warn_count", "error_count"] + [
        f"cat_{c}" for c in sorted(VALID_CATEGORIES)
    ]
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for r in rows:
            writer.writerow(r)

    report_obj = {
        "hours_covered": len(rows),
        "hourly_summary": rows,
    }
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(report_obj, indent=2) + "\n", encoding="utf-8")

    print(f"[HourlyReport] Generated {len(rows)} hourly buckets -> {out_csv} and {out_json}")
    return report_obj


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate hourly CSV/JSON health reports")
    parser.add_argument("--log-dir", default="logs")
    parser.add_argument("--out-csv", default="results/hourly_report.csv")
    parser.add_argument("--out-json", default="results/hourly_report.json")
    args = parser.parse_args()

    generate_hourly_reports(pathlib.Path(args.log_dir), pathlib.Path(args.out_csv), pathlib.Path(args.out_json))
    return 0


if __name__ == "__main__":
    sys.exit(main())


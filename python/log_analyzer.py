#!/usr/bin/env python3
"""
Log Analyzer for Low-Latency Trading Infrastructure.
Parses structured JSONL logs, classifies errors, detects recurring failures,
evaluates alert thresholds from config, and outputs a JSON analysis report.
"""

import argparse
import collections
import json
import pathlib
import sys
from typing import Dict, List

from error_classifier import VALID_CATEGORIES, classify_record


def load_config(config_path: pathlib.Path) -> Dict[str, str]:
    cfg: Dict[str, str] = {}
    if not config_path.exists():
        return cfg
    for line in config_path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if "=" in line:
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip()
    return cfg


def analyze_logs(log_dir: pathlib.Path, config: Dict[str, str]) -> Dict:
    total_records = 0
    parse_errors = 0
    level_counts = collections.Counter()
    category_counts = collections.Counter({c: 0 for c in VALID_CATEGORIES})
    event_signatures = collections.Counter()
    component_errors = collections.Counter()
    latency_spikes: List[float] = []
    packet_loss_total = 0.0
    files_scanned = []

    for path in sorted(log_dir.glob("*.jsonl")):
        files_scanned.append(path.name)
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    parse_errors += 1
                    continue

                total_records += 1
                level = str(rec.get("level", "INFO")).upper()
                level_counts[level] += 1

                cat = classify_record(rec)
                if cat != "None":
                    category_counts[cat] += 1
                    sig = f"{cat}:{rec.get('component', 'unknown')}:{rec.get('event', 'unknown')}"
                    event_signatures[sig] += 1
                    component_errors[str(rec.get("component", "unknown"))] += 1

                ev_name = str(rec.get("event", ""))
                metric = rec.get("metric_value")
                if metric is not None:
                    if ev_name == "latency_spike":
                        latency_spikes.append(float(metric))
                    elif ev_name == "sequence_gap":
                        packet_loss_total += float(metric)

    total_errors = sum(category_counts.values())
    error_rate_threshold = float(config.get("error_rate_alert_per_hour", "50"))
    pkt_loss_threshold = float(config.get("packet_loss_alert_threshold", "10"))
    p99_alert_us = float(config.get("latency_alert_p99_us", "500.0"))

    alerts = []
    if total_errors > error_rate_threshold:
        alerts.append({
            "severity": "HIGH",
            "rule": "error_rate_threshold",
            "message": f"Total classified errors ({total_errors}) exceeded threshold ({error_rate_threshold:.0f})",
        })
    if packet_loss_total > pkt_loss_threshold:
        alerts.append({
            "severity": "HIGH",
            "rule": "packet_loss_threshold",
            "message": f"Detected lost packets ({packet_loss_total:.0f}) exceeded threshold ({pkt_loss_threshold:.0f})",
        })
    if latency_spikes and max(latency_spikes) > p99_alert_us:
        alerts.append({
            "severity": "MEDIUM",
            "rule": "latency_spike_threshold",
            "message": f"Peak latency spike ({max(latency_spikes):.2f} us) exceeded threshold ({p99_alert_us:.2f} us)",
        })

    recurring = [
        {"signature": sig, "count": cnt}
        for sig, cnt in event_signatures.most_common(10)
        if cnt >= 2
    ]

    return {
        "files_scanned": files_scanned,
        "total_records": total_records,
        "json_parse_errors": parse_errors,
        "level_counts": dict(level_counts),
        "total_classified_errors": total_errors,
        "error_categories": dict(category_counts),
        "component_errors": dict(component_errors),
        "recurring_failures": recurring,
        "detected_packet_loss": packet_loss_total,
        "latency_spike_count": len(latency_spikes),
        "alerts": alerts,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze structured trading JSONL logs")
    parser.add_argument("--log-dir", default="logs", help="Directory containing *.jsonl logs")
    parser.add_argument("--config", default="config/trading_system.conf", help="Path to config file")
    parser.add_argument("--out", default="results/log_analysis.json", help="Output JSON report path")
    args = parser.parse_args()

    log_dir = pathlib.Path(args.log_dir)
    cfg = load_config(pathlib.Path(args.config))
    report = analyze_logs(log_dir, cfg)

    out_path = pathlib.Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    print(f"[LogAnalyzer] Scanned {len(report['files_scanned'])} log files, "
          f"{report['total_records']} records, {report['total_classified_errors']} classified errors, "
          f"{len(report['alerts'])} alerts -> {out_path}")
    for alert in report["alerts"]:
        print(f"  [ALERT][{alert['severity']}] {alert['message']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())


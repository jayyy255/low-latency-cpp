#!/usr/bin/env python3
"""
Latency & Benchmark Analytics for Low-Latency Trading Infrastructure.
Reads benchmark JSON files (bench_*.json) and runtime metrics JSON files,
summarizes p50/p95/p99/p99.9 latency, jitter, and throughput, computes
before/after speedups, and generates standalone SVG bar charts (no external deps).
"""

import argparse
import json
import pathlib
import sys
from typing import Dict, List, Tuple


def load_benchmarks(results_dir: pathlib.Path) -> List[Dict]:
    items: List[Dict] = []
    for path in sorted(results_dir.glob("bench_*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            items.extend(data.get("benchmarks", []))
        except Exception:
            continue
    return items


def generate_svg_bar_chart(title: str, unit: str, bars: List[Tuple[str, float, str]], out_path: pathlib.Path) -> None:
    if not bars:
        return
    width = 860
    bar_h = 34
    gap = 16
    top_margin = 60
    left_margin = 290
    right_margin = 110
    height = top_margin + len(bars) * (bar_h + gap) + 30
    max_val = max(v for _, v, _ in bars) or 1.0
    chart_w = width - left_margin - right_margin

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '  <rect width="100%" height="100%" fill="#0f172a"/>',
        f'  <text x="{width // 2}" y="34" fill="#f8fafc" font-family="monospace" font-size="18" '
        f'font-weight="bold" text-anchor="middle">{title}</text>',
    ]

    for idx, (label, val, color) in enumerate(bars):
        y = top_margin + idx * (bar_h + gap)
        w = max(4.0, (val / max_val) * chart_w)
        lines.append(
            f'  <text x="{left_margin - 12}" y="{y + 22}" fill="#e2e8f0" font-family="monospace" '
            f'font-size="13" text-anchor="end">{label}</text>'
        )
        lines.append(
            f'  <rect x="{left_margin}" y="{y}" width="{w:.1f}" height="{bar_h}" rx="4" fill="{color}"/>'
        )
        lines.append(
            f'  <text x="{left_margin + w + 8:.1f}" y="{y + 22}" fill="#f8fafc" font-family="monospace" '
            f'font-size="12">{val:,.2f} {unit}</text>'
        )

    lines.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze latency and benchmark JSON reports")
    parser.add_argument("--results-dir", default="results")
    parser.add_argument("--out", default="results/performance_summary.json")
    args = parser.parse_args()

    res_dir = pathlib.Path(args.results_dir)
    benchmarks = load_benchmarks(res_dir)

    tput_bars: List[Tuple[str, float, str]] = []
    p99_bars: List[Tuple[str, float, str]] = []

    for b in benchmarks:
        name = b["name"]
        color = "#ef4444" if "Baseline" in name else "#22c55e"
        tput_mops = float(b["throughput_ops_per_sec"]) / 1e6
        p99_ns = float(b["latency_ns"]["p99"])
        tput_bars.append((name, tput_mops, color))
        p99_bars.append((name, p99_ns, color))

    generate_svg_bar_chart(
        "Throughput Comparison (Higher is Better)",
        "Mops/s",
        tput_bars,
        res_dir / "throughput_comparison.svg",
    )
    generate_svg_bar_chart(
        "p99 Latency Comparison (Lower is Better)",
        "ns",
        p99_bars,
        res_dir / "latency_comparison.svg",
    )

    # Compute before/after comparisons
    by_name = {b["name"]: b for b in benchmarks}
    comparisons = {}
    if "MutexQueue (Baseline)" in by_name and "SPSCRingBuffer (Lock-Free)" in by_name:
        m = by_name["MutexQueue (Baseline)"]
        s = by_name["SPSCRingBuffer (Lock-Free)"]
        comparisons["spsc_vs_mutex_throughput_speedup"] = round(
            s["throughput_ops_per_sec"] / max(m["throughput_ops_per_sec"], 1.0), 2
        )
    if "OrderBook (Baseline std::map)" in by_name and "OrderBook (Optimized Pool+Flat)" in by_name:
        b = by_name["OrderBook (Baseline std::map)"]
        o = by_name["OrderBook (Optimized Pool+Flat)"]
        comparisons["orderbook_opt_vs_baseline_speedup"] = round(
            o["throughput_ops_per_sec"] / max(b["throughput_ops_per_sec"], 1.0), 2
        )

    summary = {
        "benchmark_count": len(benchmarks),
        "comparisons": comparisons,
        "benchmarks": benchmarks,
        "charts": [
            str(res_dir / "throughput_comparison.svg"),
            str(res_dir / "latency_comparison.svg"),
        ],
    }

    out_path = pathlib.Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    print(f"[LatencyAnalysis] Analyzed {len(benchmarks)} benchmarks -> {out_path}")
    for k, v in comparisons.items():
        print(f"  {k}: {v}x")
    return 0


if __name__ == "__main__":
    sys.exit(main())


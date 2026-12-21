#!/usr/bin/env python3
"""
Automatic error classifier for the Low-Latency Trading Infrastructure.
Classifies structured JSON log entries into 7 operational error categories:
  Network, MarketData, OrderBook, Memory, Concurrency, Performance, System
"""

import re
from typing import Dict, Tuple

VALID_CATEGORIES = {
    "Network",
    "MarketData",
    "OrderBook",
    "Memory",
    "Concurrency",
    "Performance",
    "System",
}

CATEGORY_RULES: Tuple[Tuple[str, re.Pattern], ...] = (
    ("Network", re.compile(r"(tcp|udp|socket|connect|bind|recv|send|timeout|multicast|disconnect|reconnect)", re.I)),
    ("MarketData", re.compile(r"(sequence_gap|malformed|checksum|duplicate_packet|out_of_order|packet_loss|bad_magic)", re.I)),
    ("OrderBook", re.compile(r"(orderbook|invalid_qty|invalid_price|inconsistent|unknown_order|price_level)", re.I)),
    ("Memory", re.compile(r"(pool_exhaust|alloc|oom|fragment|memory|bad_alloc)", re.I)),
    ("Concurrency", re.compile(r"(ring_buffer|overflow|queue_full|deadlock|mutex|sync|thread|spinlock)", re.I)),
    ("Performance", re.compile(r"(latency_spike|bottleneck|jitter|p99|slow|threshold|throughput)", re.I)),
    ("System", re.compile(r"(crash|segfault|signal|config|startup|shutdown|fatal|process)", re.I)),
)


def classify_record(record: Dict) -> str:
    """Return canonical error category for a log record, or 'None' for normal INFO/DEBUG events."""
    level = str(record.get("level", "INFO")).upper()
    explicit_cat = str(record.get("category", "None"))

    if explicit_cat in VALID_CATEGORIES:
        return explicit_cat

    if level in ("INFO", "DEBUG") and explicit_cat == "None":
        return "None"

    text = f"{record.get('component', '')} {record.get('event', '')} {record.get('message', '')}"
    for category, pattern in CATEGORY_RULES:
        if pattern.search(text):
            return category

    return "System" if level in ("WARN", "ERROR", "FATAL") else "None"


def severity_weight(level: str) -> int:
    return {
        "DEBUG": 0,
        "INFO": 1,
        "WARN": 2,
        "ERROR": 3,
        "FATAL": 4,
    }.get(level.upper(), 1)


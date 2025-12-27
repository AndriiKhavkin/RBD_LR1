#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
LR1 (Distributed DB Systems) — Apache Kafka performance tests (Variant 8 DER)
Docker-first implementation (Windows-friendly).

Runs inside your project folder with docker-compose.yml.
It calls Kafka tools inside the Kafka container via:
    docker compose exec kafka bash -lc "<kafka-command>"

Outputs:
    results/batch_linger.csv
    results/compression.csv
    results/partitions.csv
Optional plots:
    results/*.png   (requires pandas + matplotlib in your venv)

Usage:
    python lab1.py setup
    python lab1.py run
    python lab1.py plots
    python lab1.py all
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import subprocess
from pathlib import Path
from typing import Dict, List, Tuple

# ----------------- Config -----------------

PROJECT_ROOT = Path(__file__).resolve().parent
RESULTS_DIR = PROJECT_ROOT / "results"
RESULTS_DIR.mkdir(exist_ok=True)

KAFKA_CONTAINER_SERVICE = "kafka"

# Perf parsing (matches kafka-producer-perf-test output)
RE_RPS = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s+records/sec")
RE_AVG = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s+ms\s+avg\s+latency")
RE_MAX = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s+ms\s+max\s+latency")

TOPICS = [
    ("der-main", 15),
    ("der-batch-test", 10),
    ("der-comp-none", 10),
    ("der-comp-snappy", 10),
    ("der-comp-lz4", 10),
    ("der-comp-zstd", 10),
    ("der-part-10", 10),
    ("der-part-15", 15),
    ("der-part-20", 20),
]

# Default test sizes (you can change if needed)
NUM_RECORDS = 20000
RECORD_SIZE = 256
THROUGHPUT = -1

# ----------------- Helpers -----------------

def run_local(cmd: List[str], check: bool = True) -> str:
    """Run local command (docker, etc.) and return stdout+stderr text."""
    p = subprocess.run(
        cmd,
        cwd=str(PROJECT_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if check and p.returncode != 0:
        raise RuntimeError(f"Command failed ({p.returncode}): {' '.join(cmd)}\n{p.stdout}")
    return p.stdout

def run_in_kafka_container(bash_cmd: str, check: bool = True) -> str:
    """
    Run bash command inside Kafka container:
      docker compose exec kafka bash -lc "<bash_cmd>"
    """
    cmd = ["docker", "compose", "exec", KAFKA_CONTAINER_SERVICE, "bash", "-lc", bash_cmd]
    return run_local(cmd, check=check)

def ensure_docker_ready() -> None:
    run_local(["docker", "--version"], check=True)
    run_local(["docker", "compose", "version"], check=True)

def ensure_services_up() -> None:
    # If not up, user should run: docker compose up -d
    ps = run_local(["docker", "compose", "ps"], check=True)
    if "kafka" not in ps or "Up" not in ps:
        raise RuntimeError(
            "Kafka container is not running.\n"
            "Run: docker compose up -d\n\nCurrent 'docker compose ps':\n" + ps
        )

def create_topics_if_needed() -> None:
    for name, parts in TOPICS:
        cmd = (
            f'kafka-topics --bootstrap-server localhost:9092 '
            f'--create --if-not-exists --topic "{name}" '
            f'--partitions {parts} --replication-factor 1'
        )
        out = run_in_kafka_container(cmd, check=True)
        # no need to print every line; but show summary:
    topics = run_in_kafka_container("kafka-topics --bootstrap-server localhost:9092 --list", check=True)
    print("[OK] Topics list:\n" + topics.strip())

def parse_perf(log: str) -> Tuple[float, float, float]:
    rps_m = RE_RPS.search(log)
    avg_m = RE_AVG.search(log)
    max_m = RE_MAX.search(log)
    if not (rps_m and avg_m and max_m):
        raise ValueError("Cannot parse perf-test output.\nOutput:\n" + log)
    return float(rps_m.group(1)), float(avg_m.group(1)), float(max_m.group(1))

def perf_test(topic: str, producer_props: Dict[str, str]) -> Tuple[float, float, float, str]:
    """
    Run kafka-producer-perf-test inside container and return (rps, avg, max, raw_log)
    """
    props_str = " ".join([f"{k}={v}" for k, v in producer_props.items()])
    cmd = (
        f'kafka-producer-perf-test '
        f'--topic "{topic}" '
        f'--num-records {NUM_RECORDS} '
        f'--record-size {RECORD_SIZE} '
        f'--throughput {THROUGHPUT} '
        f'--producer-props bootstrap.servers=localhost:9092 {props_str}'
    )
    log = run_in_kafka_container(cmd, check=True)
    rps, avg, mx = parse_perf(log)
    return rps, avg, mx, log

def write_csv(path: Path, header: List[str], rows: List[List[object]]) -> None:
    path.parent.mkdir(exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

# ----------------- Experiments -----------------

def run_batch_linger() -> Path:
    batch_sizes = [16384, 65536, 262144]
    linger_vals = [0, 10, 50]
    out_path = RESULTS_DIR / "batch_linger.csv"

    rows: List[List[object]] = []
    for b in batch_sizes:
        for l in linger_vals:
            print(f"[RUN] batch.size={b}, linger.ms={l}")
            rps, avg, mx, _ = perf_test(
                topic="der-batch-test",
                producer_props={
                    "acks": "1",
                    "batch.size": str(b),
                    "linger.ms": str(l),
                    "compression.type": "none",
                },
            )
            rows.append([b, l, rps, avg, mx])

    write_csv(out_path,
              ["batch_size", "linger_ms", "records_per_sec", "avg_latency_ms", "max_latency_ms"],
              rows)
    print(f"[OK] Saved: {out_path}")
    return out_path

def run_compression() -> Path:
    comps = ["none", "snappy", "lz4", "zstd"]
    out_path = RESULTS_DIR / "compression.csv"

    rows: List[List[object]] = []
    for c in comps:
        topic = f"der-comp-{c}"
        print(f"[RUN] compression={c} topic={topic}")
        rps, avg, mx, _ = perf_test(
            topic=topic,
            producer_props={
                "acks": "1",
                "batch.size": "65536",
                "linger.ms": "10",
                "compression.type": c,
            },
        )
        rows.append([c, topic, rps, avg, mx])

    write_csv(out_path,
              ["compression", "topic", "records_per_sec", "avg_latency_ms", "max_latency_ms"],
              rows)
    print(f"[OK] Saved: {out_path}")
    return out_path

def run_partitions() -> Path:
    topics = [("der-part-10", 10), ("der-part-15", 15), ("der-part-20", 20)]
    out_path = RESULTS_DIR / "partitions.csv"

    rows: List[List[object]] = []
    for topic, parts in topics:
        print(f"[RUN] partitions={parts} topic={topic}")
        rps, avg, mx, _ = perf_test(
            topic=topic,
            producer_props={
                "acks": "1",
                "batch.size": "262144",
                "linger.ms": "0",
                "compression.type": "none",
            },
        )
        rows.append([topic, parts, rps, avg, mx])

    write_csv(out_path,
              ["topic", "partitions", "records_per_sec", "avg_latency_ms", "max_latency_ms"],
              rows)
    print(f"[OK] Saved: {out_path}")
    return out_path

# ----------------- Plots (optional) -----------------

def make_plots() -> None:
    try:
        import pandas as pd
        import matplotlib.pyplot as plt
    except ModuleNotFoundError as e:
        raise RuntimeError(
            "Missing pandas/matplotlib in your current Python environment.\n"
            "Install in venv:\n"
            "  python -m pip install pandas matplotlib\n"
            "Then run:\n"
            "  python lab1.py plots\n"
        ) from e

    # Batch/Linger plots: one line per batch.size
    df = pd.read_csv(RESULTS_DIR / "batch_linger.csv")
    for b in sorted(df["batch_size"].unique()):
        sub = df[df["batch_size"] == b].sort_values("linger_ms")
        plt.figure()
        plt.plot(sub["linger_ms"], sub["records_per_sec"], marker="o")
        plt.xlabel("linger.ms")
        plt.ylabel("records/sec")
        plt.title(f"Throughput vs linger.ms (batch.size={b})")
        plt.grid(True)
        plt.savefig(RESULTS_DIR / f"batch_{b}_throughput.png", dpi=200)
        plt.close()

    # Compression
    dc = pd.read_csv(RESULTS_DIR / "compression.csv")
    plt.figure()
    plt.bar(dc["compression"], dc["records_per_sec"])
    plt.xlabel("compression.type")
    plt.ylabel("records/sec")
    plt.title("Throughput by compression")
    plt.grid(True, axis="y")
    plt.savefig(RESULTS_DIR / "compression_throughput.png", dpi=200)
    plt.close()

    # Partitions
    part_file = RESULTS_DIR / "partitions.csv"
    if part_file.exists():
        dp = pd.read_csv(part_file)
        plt.figure()
        plt.plot(dp["partitions"], dp["records_per_sec"], marker="o")
        plt.xlabel("partitions")
        plt.ylabel("records/sec")
        plt.title("Throughput vs partitions")
        plt.grid(True)
        plt.savefig(RESULTS_DIR / "partitions_throughput.png", dpi=200)
        plt.close()

    print("[OK] Plots saved to results/")

# ----------------- CLI -----------------

def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("setup", help="Check docker, check services, create topics")
    sub.add_parser("run", help="Run all experiments (batch+compression+partitions)")
    sub.add_parser("plots", help="Build plots from results/*.csv (needs pandas/matplotlib)")
    sub.add_parser("all", help="setup + run + plots (plots optional)")

    args = parser.parse_args()

    if args.cmd in ("setup", "all", "run", "plots"):
        ensure_docker_ready()
        ensure_services_up()

    if args.cmd in ("setup", "all"):
        create_topics_if_needed()

    if args.cmd in ("run", "all"):
        run_batch_linger()
        run_compression()
        run_partitions()

    if args.cmd in ("plots", "all"):
        make_plots()

    return 0

if __name__ == "__main__":
    raise SystemExit(main())

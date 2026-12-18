#!/usr/bin/env python3
"""Generate a deterministic Parquet dataset; verify and time every configuration."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import sys
import time

import duckdb


def sql_path(path):
    return "'" + str(path.resolve()).replace("'", "''") + "'"


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def measure(command, result, stats):
    with result.open("wb") as out, stats.open("wb") as err:
        started = time.perf_counter()
        time_bin = os.environ.get("SPILLWAY_TIME", "/usr/bin/time")
        timer = [time_bin, "-l"] if sys.platform == "darwin" else [
            time_bin, "-f", "spillway_rss_kib=%M",
        ]
        proc = subprocess.run(timer + command, stdout=out, stderr=err)
        elapsed = time.perf_counter() - started
    log = stats.read_text()
    if proc.returncode:
        raise RuntimeError(log)
    if sys.platform == "darwin":
        rss = int(re.search(r"(\d+)\s+maximum resident set size", log)[1])
    else:
        rss = 1024 * int(re.search(r"spillway_rss_kib=(\d+)", log)[1])
    counters = next(line for line in log.splitlines() if line.startswith("{"))
    return {**json.loads(counters), "seconds": elapsed, "peak_rss_bytes": rss}



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/spillway"))
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--groups", type=int, default=20_000)
    parser.add_argument("--min-amount", type=int, default=100)
    parser.add_argument("--budgets-kib", type=int, nargs="+", default=[64, 512, 8192])
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--out", type=Path, default=Path("benchmark-output"))
    a = parser.parse_args()
    if min(a.rows, a.groups, a.repeat, *a.budgets_kib) < 1:
        parser.error("rows, groups, repeat and budgets must be positive")
    a.out.mkdir(parents=True, exist_ok=True)
    data = a.out / "events.parquet"
    expected = a.out / "reference.csv"
    result = a.out / "spillway.csv"
    stats = a.out / "last-run.json"
    db = duckdb.connect()
    source = f"read_parquet({sql_path(data)})"
    db.execute(f"""COPY (
        SELECT (((i * 104729) % {a.groups}) - {a.groups // 2})::BIGINT AS group_id,
               (((i * 48271) % 5003) - 700)::BIGINT AS amount_cents,
               i::BIGINT AS unused_event_id
        FROM range({a.rows}) t(i)
    ) TO {sql_path(data)} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384)""")
    db.execute(f"""COPY (
        SELECT group_id, count(*) AS row_count, sum(amount_cents) AS total_cents
        FROM {source} WHERE amount_cents >= ({a.min_amount})
        GROUP BY group_id ORDER BY group_id
    ) TO {sql_path(expected)} (FORMAT CSV, HEADER TRUE)""")
    expected_hash = digest(expected)
    db.close()
    raw, summary = [], []
    for kib in a.budgets_kib:
        runs = []
        for iteration in range(1, a.repeat + 1):
            measured = measure(
                [str(a.binary.resolve()), str(kib * 1024), str(a.min_amount), str(data), str(a.out)],
                result, stats,
            )
            if digest(result) != expected_hash:
                raise RuntimeError(f"Result differs from DuckDB at {kib} KiB, trial {iteration}")
            runs.append(measured)
            raw.append({"budget_kib": kib, "trial": iteration, **measured})
        first = runs[0]
        summary.append({
            "budget_kib": kib,
            "seconds_median": round(statistics.median(r["seconds"] for r in runs), 6),
            "peak_rss_bytes_median": int(statistics.median(r["peak_rss_bytes"] for r in runs)),
            **{k: first[k] for k in ("scanned", "selected", "groups", "runs", "merges",
                                    "spill_bytes_read", "spill_bytes_written")},
            "verified": True,
        })
    for name, records in (("summary.csv", summary), ("trials.csv", raw)):
        with (a.out / name).open("w", newline="") as stream:
            w = csv.DictWriter(stream, fieldnames=records[0], lineterminator="\n")
            w.writeheader()
            w.writerows(records)
    metadata = {
        "platform": platform.platform(), "architecture": platform.machine(),
        "duckdb": duckdb.__version__, "dataset_rows": a.rows, "repeat": a.repeat,
        "group_domain_size": a.groups, "min_amount_cents": a.min_amount,
        "reference_sha256": expected_hash,
    }
    (a.out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    print((a.out / "summary.csv").read_text(), end="")


if __name__ == "__main__":
    main()

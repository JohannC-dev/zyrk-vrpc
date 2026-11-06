#!/usr/bin/env python3
"""Alternate complete local queries and require the independently checked result set."""
import json
from pathlib import Path
import statistics
import subprocess
import sys


def main():
    work, output, reference = map(Path, sys.argv[1:])
    output.mkdir(exist_ok=False)
    expected = json.loads(reference.read_text())["matched_series"]
    binary = "target/release/examples/price_signal_audit"
    reports = {name: [] for name in ("daily", "temporal", "packed")}
    for repeat in range(5):
        for name in reports:
            command = "query" if name == "daily" else "temporal-query"
            report = output / f"{name}-{repeat+1}.json"
            subprocess.run([sys.executable, "scripts/measure-price-signals.py", str(report),
                            binary, command, str(work), name, "11", "15000", "both"],
                           check=True, stdout=subprocess.DEVNULL)
            measured = json.loads(report.read_text())
            result = json.loads(report.with_suffix(".stdout.log").read_text())
            assert measured["exit_code"] == result["failures"] == 0
            assert result["matched_series"] == expected, (name, repeat)
            reports[name].append(measured)
            print(name, repeat+1, measured["wall_seconds"], "seconds; identical", len(expected), flush=True)
    summary = {"reference": str(reference), "matches": len(expected), "failures": 0,
               "cache_policy": "OS cache not purged; repeated local reads", "versions": {}}
    for name, runs in reports.items():
        seconds = [r["wall_seconds"] for r in runs]
        summary["versions"][name] = {
            "runs": len(runs), "wall_seconds": seconds,
            "median_seconds": statistics.median(seconds),
            "range_seconds": [min(seconds), max(seconds)],
            "peak_rss_bytes": max(r["peak_rss_bytes"] for r in runs),
            "index_bytes": (work / f"{name}.sqlite").stat().st_size}
    (output / "summary.json").write_text(json.dumps(summary, indent=2)+"\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()

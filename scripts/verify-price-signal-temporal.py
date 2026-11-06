#!/usr/bin/env python3
"""Compare packed and relational proofs on local data and check rejection paths."""
import hashlib
import itertools
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile


def main():
    work, output = map(Path, sys.argv[1:])
    if output.exists():
        raise SystemExit("refusing to overwrite report")
    binary = "target/release/examples/price_signal_audit"
    manifest = json.loads((work / "manifest.json").read_text())
    start, end = manifest["since_ms"], manifest["until_ms"]
    day = start + 86_400_000
    cases = [(f, d, m, []) for f, d, m in itertools.product(
        [2, 4, 11], [15_000, 60_000, 3_600_000], ["rise", "fall", "both"])]
    cases += [(f, 15_000, m, bounds) for f, m, bounds in itertools.product(
        [2, 4, 11], ["rise", "fall", "both"], [[start, day], [day-15_000, day+15_000]])]
    results = []
    with tempfile.TemporaryDirectory(prefix="price-temporal-check-") as tmp:
        tmp = Path(tmp)
        for i, (factor, duration, mode, bounds) in enumerate(cases):
            expected = None
            resources = {}
            for name in ["temporal", "packed"]:
                report = tmp / f"{i}-{name}.json"
                subprocess.run([sys.executable, "scripts/measure-price-signals.py", str(report), binary,
                                "temporal-query", str(work), name, str(factor), str(duration), mode,
                                *map(str, bounds)], check=True, stdout=subprocess.DEVNULL)
                result = json.loads(report.with_suffix(".stdout.log").read_text())
                assert result["failures"] == 0
                answer = {k: result[k] for k in ["matched_series", "proofs", "intervals_read"]}
                if expected is None:
                    expected = answer
                else:
                    assert answer == expected, (factor, duration, mode, bounds)
                measured = json.loads(report.read_text())
                resources[name] = {k: measured[k] for k in ["wall_seconds", "peak_rss_bytes"]}
                report.with_suffix(".stdout.log").unlink()
            results.append({"factor": factor, "duration_ms": duration, "mode": mode,
                            "bounds": bounds or [start, end], "matches": len(expected["matched_series"]),
                            "identical_proofs": True, "resources": resources,
                            "answer_sha256": hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()})
            print(f"{i+1}/{len(cases)} identical proofs: {factor} {duration} {mode} {bounds}", flush=True)
        source = sqlite3.connect(f"file:{work / 'packed.sqlite'}?mode=ro", uri=True)
        metadata = dict(source.execute("SELECT key,value FROM meta"))
        source.close()
        negative = []
        for case, error in [("incomplete", "incomplete or unsupported index"),
                            ("revision", "source revision changed"),
                            ("bounds", "query outside index coverage")]:
            meta = metadata.copy()
            if case == "incomplete":
                meta["complete"] = "false"
            elif case == "revision":
                rev = json.loads(meta["revisions"])
                rev[next(iter(rev))] += "-invalid-test"
                meta["revisions"] = json.dumps(rev)
            db = sqlite3.connect(tmp / f"{case}.sqlite")
            db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)")
            db.executemany("INSERT INTO meta VALUES(?,?)", meta.items())
            db.commit()
            db.close()
            command = [binary, "temporal-query", str(tmp), case, "11", "15000", "both"]
            if case == "bounds":
                command += [str(start-1), str(end)]
            rejected = subprocess.run(command, capture_output=True, text=True)
            assert rejected.returncode != 0 and error in rejected.stderr, (case, rejected.stderr)
            negative.append({"case": case, "rejected": True, "message": rejected.stderr.strip()})
    output.write_text(json.dumps({"cases": results, "negative_controls": negative, "failures": 0,
                                 "scope": "same matcher, exact row/packed proof equality; not an independent full-history oracle"}, indent=2)+"\n")


if __name__ == "__main__":
    main()

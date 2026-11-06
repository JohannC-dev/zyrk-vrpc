#!/usr/bin/env python3
"""Measure candidate selection only. Exact matching still requires source replay."""
import json
from pathlib import Path
import sqlite3
import statistics
import sys
import time


def main():
    source, output = map(Path, sys.argv[1:])
    if output.exists():
        raise SystemExit("refusing to overwrite report")
    db = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    assert db.execute("select value from meta where key='complete'").fetchone()[0] == 'true'
    series = db.execute("select count(distinct series) from coverage where operations>0").fetchone()[0]
    queries = []
    for both in (False, True):
        for factor in (2, 4, 11):
            for seconds in (15, 30, 60, 300, 3600):
                queries.append((both, factor, seconds))
    reports = {q: {"both":q[0], "factor":q[1], "duration_seconds":q[2], "runs_seconds":[]} for q in queries}
    for repeat in range(5):
        for both, factor, seconds in queries[::1 if repeat % 2 == 0 else -1]:
            sql = "select distinct series from minima where direction=0 and factor=?1 and elapsed_ms<=?2"
            if both:
                sql += " intersect select distinct series from minima where direction=1 and factor=?1 and elapsed_ms<=?2"
            sql += " order by series"
            started = time.perf_counter()
            ids = [r[0] for r in db.execute(sql, (factor, seconds*1000))]
            elapsed = time.perf_counter()-started
            r = reports[both, factor, seconds]
            if repeat:
                assert ids == r["ids"], "non-repeatable candidate set"
            else:
                r["ids"] = ids
            r["runs_seconds"].append(elapsed)
    for r in reports.values():
        r["candidates"] = len(r.pop("ids"))
        r["median_seconds"] = statistics.median(r["runs_seconds"])
        r["range_seconds"] = [min(r["runs_seconds"]), max(r["runs_seconds"])]
    result = {"stage":"candidate_selection_only", "source_index_bytes":source.stat().st_size,
              "active_series":series, "failures":0, "queries":list(reports.values())}
    output.write_text(json.dumps(result, indent=2)+"\n")
    print(json.dumps({k:v for k,v in result.items() if k!='queries'}))


if __name__ == "__main__":
    main()

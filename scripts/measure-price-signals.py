#!/usr/bin/env python3
"""Run one local audit stage with a memory limit and save OS measurements."""
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import threading
import time


def main():
    output = Path(sys.argv[1])
    command = sys.argv[2:]
    if output.exists() or not command:
        raise SystemExit("usage: measure-price-signals.py NEW_REPORT COMMAND...")
    cap = 768 * 1024 * 1024

    def limits():
        resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
        os.nice(10)

    started = time.monotonic()
    load = os.getloadavg()
    samples = []
    with output.with_suffix(".stdout.log").open("w") as stdout, output.with_suffix(".stderr.log").open("w") as stderr:
        child = subprocess.Popen(command, stdout=stdout, stderr=stderr, preexec_fn=limits)
        stopped = threading.Event()

        def sample():
            while not stopped.is_set():
                try:
                    io = dict(line.split(": ") for line in Path(f"/proc/{child.pid}/io").read_text().splitlines())
                    state = Path(f"/proc/{child.pid}/stat").read_text().split()
                    samples.append({"seconds": time.monotonic()-started, "io": {k:int(v) for k,v in io.items()},
                                    "cpu_ticks": int(state[13])+int(state[14]), "rss_bytes": int(state[23])*os.sysconf("SC_PAGE_SIZE")})
                except (FileNotFoundError, ProcessLookupError):
                    pass
                stopped.wait(1)

        monitor = threading.Thread(target=sample)
        monitor.start()
        _, status, usage = os.wait4(child.pid, 0)
        elapsed = time.monotonic()-started
        child.returncode = os.waitstatus_to_exitcode(status)
        stopped.set()
        monitor.join()
    result = {"measurement_version":2,"command":command,"host":os.uname().nodename,"wall_seconds":elapsed,
              "user_seconds":usage.ru_utime,"system_seconds":usage.ru_stime,"peak_rss_bytes":usage.ru_maxrss*1024,
              "major_faults":usage.ru_majflt,"block_inputs":usage.ru_inblock,"block_outputs":usage.ru_oublock,
              "address_space_cap_bytes":cap,"exit_code":child.returncode,"cores":os.cpu_count(),
              "load_before":load,"load_after":os.getloadavg(),"samples":samples}
    output.write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps({k:v for k,v in result.items() if k!="samples"}))
    raise SystemExit(child.returncode)


if __name__ == "__main__":
    main()

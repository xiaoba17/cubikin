"""Summarise a completed TestCompareStartup CSV using nearest-rank P95."""
import csv
import math
from statistics import mean, median
import sys


def report(rows):
    modes = {row["backend"] for row in rows}
    if modes not in ({"simulation"}, {"kvm"}) or len(rows) != 68:
        raise ValueError("expected one backend, two setup rows and 33 pairs")
    print("Backend", modes.pop())
    failures = [row for row in rows if row["error"]]
    if failures:
        raise ValueError(f"{len(failures)} failed attempts, first error: {failures[0]['error']}")
    setup = {row["path"]: row for row in rows if row["series"] == "setup"}
    snapshot = setup["snapshot"]
    print(f"Snapshot {int(snapshot['total_ns']) / 1e6:.2f} ms, "
          f"{int(snapshot['logical_bytes']) / 2**20:.2f} MiB logical, "
          f"{int(snapshot['allocated_bytes']) / 2**20:.2f} MiB allocated")
    means = {}
    seen = {snapshot["id"]}
    print("path   stage           mean_ms   p50_ms   p95_ms")
    for path in ("cold", "clone"):
        cases = [r for r in rows if r["path"] == path]
        stages = ["admit_ns", "disk_ns", "runtime_create_ns", "load_ns", "start_ns", "ready_wait_ns", "command_ns"]
        if [(r["series"], int(r["pair"])) for r in cases] != [
            ("warmup" if n <= 3 else "sample", n) for n in range(1, 34)
        ]:
            raise ValueError(f"incomplete or duplicate {path} pairs")
        for r in cases:
            if path == "cold" and int(r["load_ns"]) != 0:
                raise ValueError("unexpected restore on cold path")
            if r["id"] in seen or not r["id"]:
                raise ValueError("missing or reused instance ID")
            seen.add(r["id"])
            if sum(int(r[k]) for k in stages) != int(r["total_ns"]) or any(int(r[k]) < 0 for k in stages):
                raise ValueError(f"inconsistent timings for {r['id']}")
        for key in stages + ["total_ns"]:
            values = sorted(int(r[key]) / 1e6 for r in cases if r["series"] == "sample")
            p95 = values[math.ceil(.95 * len(values)) - 1]
            print(f"{path:6} {key[:-3]:14} {mean(values):9.3f} {median(values):8.3f} {p95:8.3f}")
            if key == "total_ns":
                means[path] = mean(values)
    delta = means["cold"] - means["clone"]
    print(f"Mean saved per clone: {delta:.3f} ms")
    if delta > 0:
        for key in ("snapshot", "seed_to_destroy"):
            print(f"Break-even ({key}): {math.ceil(int(setup[key]['total_ns']) / 1e6 / delta)} uses")
    else:
        print("No positive time saving at this load.")


if __name__ == "__main__":
    with open(sys.argv[1], newline="", encoding="utf-8") as source:
        report(list(csv.DictReader(source)))

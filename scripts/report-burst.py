"""Summarize independent 8-request bursts, excluding pre-fill from batch time."""
from collections import Counter, defaultdict
import csv
from math import ceil
from statistics import mean, median
import sys


def percentiles(values):
    ordered = sorted(values)
    n = len(ordered)
    p99 = f"{ordered[ceil(.99 * n) - 1]:.3f}" if n >= 100 else "n/a"
    return f"p50={median(ordered):.3f} p95={ordered[ceil(.95 * n) - 1]:.3f} p99={p99}"


def report(rows):
    groups = defaultdict(list)
    seen = set()
    batches = {}
    for row in rows:
        key = row["backend"], row["source"], int(row["pool"])
        groups[key].append(row)
        outcome = row["outcome"]
        if outcome not in {"ok", "error", "timeout", "cancelled"} or (outcome == "ok") == bool(row["error"]):
            raise ValueError(f"inconsistent outcome for {key}")
        if row["hit"] not in {"true", "false"} or (key[2] == 0 and row["hit"] == "true"):
            raise ValueError(f"inconsistent pool hit for {key}")
        if outcome == "ok":
            if not row["id"] or row["id"] in seen:
                raise ValueError("duplicate or empty sandbox ID")
            seen.add(row["id"])
        wait, latency, duration = (int(row[k]) for k in ("wait_ns", "delivery_ns", "batch_ns"))
        if not 0 <= wait <= latency <= duration or duration <= 0:
            raise ValueError(f"inconsistent timings for {key}")
        if int(row["idle_budget_mib"]) != key[2] * 512:
            raise ValueError(f"inconsistent idle budget for {key}")
        if key[0] == "kvm" and (int(row["idle_rss_kib"]) > 0) != (key[2] > 0):
            raise ValueError(f"inconsistent RSS for {key}")
        batch = key, int(row["round"])
        values = duration, row["idle_rss_kib"]
        if batches.setdefault(batch, values) != values:
            raise ValueError(f"inconsistent batch measurements for {batch}")

    if {key[0] for key in groups} not in ({"kvm"}, {"simulation"}) or {key[1:] for key in groups} != {
        ("cold", 0), ("clone", 0), ("clone", 1), ("clone", 2)
    }:
        raise ValueError("expected all four policies for one backend")
    expected = {i: 8 for i in range(1, 16)}
    for key, group in groups.items():
        if Counter(int(r["round"]) for r in group) != expected:
            raise ValueError(f"incomplete burst for {key}")

    for key, group in groups.items():
        successes = [r for r in group if r["outcome"] == "ok"]
        outcomes = Counter(r["outcome"] for r in group)
        hits = sum(r["hit"] == "true" for r in successes)
        samples = [batches[key, i] for i in expected]
        seconds = sum(duration for duration, _ in samples) / 1e9
        rss = [int(kib) / 1024 for _, kib in samples if kib]
        print(*key, f"success={len(successes)}/{len(group)} hits={hits} "
              f"timeout={outcomes['timeout']} cancelled={outcomes['cancelled']} errors={outcomes['error']} "
              f"throughput={len(successes)/seconds:.2f}/s idle_budget={group[0]['idle_budget_mib']} MiB "
              f"mean_idle_RSS_MiB={round(mean(rss), 2) if rss else 'n/a'}")
        for label in ("all", "hit", "miss"):
            subset = [r for r in successes if label == "all" or (label == "hit") == (r["hit"] == "true")]
            if not subset:
                continue
            latency = [int(r["delivery_ns"]) / 1e6 for r in subset]
            wait = [int(r["wait_ns"]) / 1e6 for r in subset]
            print(f"  {label} n={len(subset)} wait_ms mean={mean(wait):.3f} {percentiles(wait)}")
            print(f"    delivery_ms {percentiles(latency)}")


if __name__ == "__main__":
    with open(sys.argv[1], newline="", encoding="utf-8") as source:
        report(csv.DictReader(source))

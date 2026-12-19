"""Compare two load bench JSONL files from the same host and workload."""

import argparse
import json
from statistics import median


def read(path):
    runs = {}
    current = None
    with open(path, encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            if "initial" in row:
                if current is not None:
                    raise ValueError(f"{path} lacks a cleanup record")
                current = (
                    row["clients"],
                    row.get("ids", True),
                    row["mixed"],
                    row.get("pattern", "fixed"),
                    row.get("rate", 0),
                )
                runs.setdefault(current, [])
            elif "calls" in row:
                if current is None or row["clients"] != current[0]:
                    raise ValueError(f"{path} has mismatched samples")
                if current[3] == "background":
                    row["cancel_p99_us"] = row["cancel"]["p99_us"]
                runs[current].append(row)
            elif "released" in row:
                current = None
    if current is not None or not runs or any(len(v) < 3 for v in runs.values()):
        raise ValueError(f"{path} needs complete runs and at least three samples per case")
    return runs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    parser.add_argument("--tolerance", type=float, required=True, help="percent change")
    args = parser.parse_args()
    if not 0 <= args.tolerance < 100:
        parser.error("tolerance must be in [0, 100)")
    a, b = read(args.baseline), read(args.candidate)
    if a.keys() != b.keys():
        parser.error("different workload sets")
    failed = False
    for case in sorted(a):
        metrics = ["ops_s", "p999_us", "server_cpu_us_per_call"]
        if case[3] == "background":
            metrics.append("cancel_p99_us")
        for metric in metrics:
            old, new = (median(r[metric] for r in runs[case]) for runs in (a, b))
            delta = 100 * (new / old - 1)
            worse = (-delta if metric == "ops_s" else delta) > args.tolerance
            failed |= worse
            print(case, metric, f"{delta:+.1f}%", "regression" if worse else "ok")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Sums up what cost_calibration.py measured.

    cost_calibration_summary.py <plans file> <times file> [baseline config, default: the first one]

The plans file is that of --plans, the times file that of a run with --distinct (or of one that timed every
configuration). Lines of the two belong together when their first columns are the same (the tag, and before it any
columns that were added, such as the round of the measurement). Prints, per group of lines, benchmark and
configuration: the seconds all queries took together, each at the time of the plan the configuration gives it, the
change against the baseline configuration, and the queries that are faster or slower than under it by more than
15% and 100 ms. A query that timed out counts as its timeout.
"""
import sys


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    plans_lines = open(sys.argv[1]).read().splitlines()
    times_lines = open(sys.argv[2]).read().splitlines()
    plan_at = plans_lines[0].split("\t").index("plan_md5")
    median_at = times_lines[0].split("\t").index("median_ms")
    md5, order = {}, {}
    for line in plans_lines[1:]:
        cells = line.split("\t")
        group, query, config = tuple(cells[: plan_at - 2]), cells[plan_at - 2], cells[plan_at - 1]
        md5[(group, query, config)] = cells[plan_at]
        configs = order.setdefault(group, [])
        if config not in configs:
            configs.append(config)
    ms = {}
    for line in times_lines[1:]:
        cells = line.split("\t")
        group, query, config = tuple(cells[: median_at - 2]), cells[median_at - 2], cells[median_at - 1]
        value = float(cells[median_at]) if cells[median_at].isdigit() else 600000.0
        ms[(group, query, "single" if config == "single" else md5.get((group, query, config)))] = value
    print("\t".join(plans_lines[0].split("\t")[: plan_at - 2] + ["config", "total_s", "change", "faster", "slower"]))
    for group, configs in order.items():
        baseline = sys.argv[3] if len(sys.argv) > 3 else configs[0]
        queries = sorted({q for g, q, _ in md5 if g == group}, key=int)

        def time_of(query, config):
            return ms.get((group, query, "single" if config == "single" else md5[(group, query, config)]))

        base = {q: time_of(q, baseline) for q in queries}
        for config in ["single"] + configs:
            if any(time_of(q, config) is None for q in queries) or any(base[q] is None for q in queries):
                continue
            total = sum(time_of(q, config) for q in queries)
            faster = ["q%s %d->%d" % (q, base[q], time_of(q, config)) for q in queries
                      if time_of(q, config) < base[q] * 0.85 and base[q] - time_of(q, config) > 100]
            slower = ["q%s %d->%d" % (q, base[q], time_of(q, config)) for q in queries
                      if time_of(q, config) > base[q] * 1.15 and time_of(q, config) - base[q] > 100]
            print("\t".join(list(group) + [config, "%.1f" % (total / 1000),
                                           "%+.1f%%" % ((total / sum(base.values()) - 1) * 100),
                                           ", ".join(faster) or "-", ", ".join(slower) or "-"]))


if __name__ == "__main__":
    main()

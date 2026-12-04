"""Compare aggregation strategies and emit the segment report."

Run::

    python3 -m opsan.cli suite            # all scenarios, both strategies
    python3 -m opsan.cli run cpu_clean    # one scenario, full report
"""

from __future__ import annotations

import argparse
import json
import sys

from .analyze import analyse, misjudgements, score, segments
from .model import Stream
from .scenarios import SCENARIOS, get
from .synth import generate, save, load

STRATEGIES = ("container_mean", "contention_aligned")


def streams_of(series) -> dict[str, Stream]:
    return {k: Stream(name=k, samples=list(v)) for k, v in series.streams.items()}


def run_scenario(sc, width: float = 60.0, strategy: str = "contention_aligned"):
    series = generate(sc)
    streams = streams_of(series)
    verdicts = analyse(streams, series.residency, width=width, strategy=strategy)
    truth = series.truth()
    counts = score(verdicts, truth["window"][0], truth["window"][1], truth["bottleneck"])
    return series, verdicts, counts


def compare(sc, width: float = 60.0):
    rows = {}
    for strat in STRATEGIES:
        _, verdicts, counts = run_scenario(sc, width=width, strategy=strat)
        rows[strat] = {"counts": counts, "misjudgements": misjudgements(counts),
                       "right": counts["right"], "pair_ok": counts["pair_ok"]}
    return rows


def cmd_suite(args) -> int:
    total = {s: 0 for s in STRATEGIES}
    print(f"{'scenario':22s} {'truth':9s} {'strategy':20s} {'right':>5s} {'pair':>5s} {'wrong':>6s} {'missed':>7s} {'false':>6s} {'excl':>5s} {'misjudged':>10s}")
    print("-" * 108)
    for sc in SCENARIOS:
        rows = compare(sc, width=args.width)
        for strat in STRATEGIES:
            r = rows[strat]
            c = r["counts"]
            total[strat] += r["misjudgements"]
            print(
                f"{sc.name:22s} {sc.bottleneck:9s} {strat:20s} "
                f"{c['right']:5d} {c['pair_ok']:5d} {c['wrong_cause']:6d} "
                f"{c['missed']:7d} {c['false_alarm']:6d} {c['pair_excludes']:5d} "
                f"{r['misjudgements']:10d}"
            )
        print()
    print("-" * 108)
    winner = min(total, key=lambda s: total[s])
    print(f"TOTAL misjudgements: " + "  ".join(f"{s}={total[s]}" for s in STRATEGIES))
    print(f"lower is better -> {winner}")
    if args.json:
        print(json.dumps(total))
    return 0


def cmd_run(args) -> int:
    sc = get(args.scenario)
    series, verdicts, counts = run_scenario(sc, width=args.width, strategy=args.strategy)
    print(f"scenario: {sc.name}  truth: {sc.bottleneck} in [{sc.start:.0f},{sc.end:.0f}]")
    print(f"clock faults: {sc.clock_faults or '-'}   moves: {sc.moves or '-'}")
    print(f"counts: {counts}   misjudgements={misjudgements(counts)}")
    print()
    print("segments:")
    for seg in segments(verdicts):
        print("  " + seg.describe())
    if args.save:
        save(series, args.save)
        print(f"\nsaved raw series -> {args.save}")
    return 0


def cmd_segments(args) -> int:
    """Print the cause / pair boundary map only."""
    sc = get(args.scenario)
    series, verdicts, _ = run_scenario(sc, width=args.width, strategy=args.strategy)
    can_cause = [s for s in segments(verdicts) if s.kind == "cause"]
    only_pair = [s for s in segments(verdicts) if s.kind == "pair"]
    print(f"== {sc.name} ({sc.bottleneck}) ==")
    print(f"windows where a single cause is defensible: {len(can_cause)}")
    for s in can_cause:
        print("  " + s.describe())
    print(f"windows where only two hypotheses survive:  {len(only_pair)}")
    for s in only_pair:
        print("  " + s.describe())
    return 0


def cmd_answer(args) -> int:
    """The question the tool exists to answer, per scenario.

    For each infected scenario, list which windows can name one cause and
    which can only keep two hypotheses -- and whether the truth survives in
    the kept pair.
    """
    print(f"{'scenario':22s} {'truth':9s} {'cause_wins':>10s} {'pair_wins':>10s} "
          f"{'quiet':>6s} {'truth_in_pair':>13s} {'verdict':>12s}")
    print("-" * 90)
    for sc in SCENARIOS:
        if sc.bottleneck == "none":
            continue
        series, verdicts, counts = run_scenario(sc, width=args.width, strategy="contention_aligned")
        cause_w = sum(1 for v in verdicts if v.kind == "cause")
        pair_w = sum(1 for v in verdicts if v.kind == "pair")
        quiet = sum(1 for v in verdicts if v.kind in ("none", "unknown"))
        pairs_inside = [v for v in verdicts
                        if v.kind == "pair"
                        and v.window.start_mono < sc.end
                        and v.window.end_mono > sc.start]
        kept = sum(1 for v in pairs_inside if sc.bottleneck in v.alternatives)
        verdict = "diagnosable" if misjudgements(counts) == 0 else f"{misjudgements(counts)} errors"
        print(f"{sc.name:22s} {sc.bottleneck:9s} {cause_w:10d} {pair_w:10d} "
              f"{quiet:6d} {f'{kept}/{len(pairs_inside)}':>13s} {verdict:>12s}")
    print()
    print("cause_wins   windows that named a single cause")
    print("pair_wins    windows that kept two hypotheses")
    print("truth_in_pair  of the pair windows overlapping the true bottleneck,")
    print("               how many kept the truth as one of the two")
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="opsan")
    p.add_argument("--width", type=float, default=60.0, help="window width in seconds")
    sub = p.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("suite", help="compare strategies across all scenarios")
    ps.add_argument("--json", action="store_true")
    ps.set_defaults(fn=cmd_suite)

    pr = sub.add_parser("run", help="one scenario with segment report")
    pr.add_argument("scenario")
    pr.add_argument("--strategy", choices=STRATEGIES, default="contention_aligned")
    pr.add_argument("--save")
    pr.set_defaults(fn=cmd_run)

    pg = sub.add_parser("segments", help="cause vs pair boundary map")
    pg.add_argument("scenario")
    pg.add_argument("--strategy", choices=STRATEGIES, default="contention_aligned")
    pg.set_defaults(fn=cmd_segments)

    pa = sub.add_parser("answer", help="cause-vs-pair summary across scenarios")
    pa.set_defaults(fn=cmd_answer)

    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())

# opsan — container bottleneck analyser

Links four host-scraped signals that are usually read in isolation —
CPU wait/steal, device throughput, device queue saturation, and cgroup
throttling — under a sampling clock that is itself audited, plus a
container-residency timeline that separates *migration* from *counter reset*.

The point is not a dashboard. It answers a narrower question:

> Given only per-host aggregated counters, container migrations and counter
> resets, **which windows contain enough evidence to name a root cause, and
> which windows only support two competing hypotheses?**

Pure Python 3 standard library. No dependencies, no install step.

## Quick start

```bash
python3 -m opsan.cli suite            # head-to-head: container-mean vs contention-aligned
python3 -m opsan.cli answer           # per-scenario cause / pair / quiet breakdown
python3 -m opsan.cli segments cpu_migration_split   # the cause-vs-pair boundary map
python3 -m opsan.cli run throttle_mix --strategy container_mean
python3 -m unittest discover -s tests -v
```

## What the data model gets right

Four failure modes dominate naive analysis of this data, and each is handled
explicitly rather than papered over:

| Artefact | Naive reading | What opsan does |
|---|---|---|
| **Migration** | host aggregate drops → "throughput fell" | residency timeline marks the window `contaminated`; a byte drop caused by lost containers is not read as device slowdown |
| **Counter reset** | counter goes backwards → clamp to 0 → fake trough | flagged as `reset`; the last reliable rate is carried across the gap so a reset is not mistaken for a burst or a cliff |
| **Clock jump / drift** | wall-clock step makes rates wrong | audited separately: `jump` and `drift` are *alignment* faults that leave monotonic rate arithmetic intact; only `stall` (missed scrapes) corrupts the denominator |
| **Stall** | a long monotonic gap hides work | window loses its `trusted` flag and is downgraded to two hypotheses |

All rate division uses the **monotonic** clock. Wall stamps are for reporting
and for aligning externally-stamped events only.

## Two aggregation strategies

The experiment compares the strategy a host-only dashboard is forced into
against one that respects topology:

- **`container_mean`** — one global per-host median, then divide each window
  by the container count resident at that moment. A migration changes the
  count *and* the aggregate, so the same physical work is divided by different
  denominators before and after the move → a spurious level shift. It also
  reads a single elevated channel and names a cause unconditionally.
- **`contention_aligned`** — baseline per *constant-membership segment*, on the
  raw host aggregate, compared only within that segment; and when the window
  spans a migration/reset or a stall, it refuses to name one cause and returns
  the two strongest surviving hypotheses instead.

## Result (window width 60 s, all scenarios)

```
scenario               truth     strategy             right  pair  wrong  missed  false  excl  misjudged
cpu_clean              cpu       container_mean           8     0      0       0      0     0          0
cpu_clean              cpu       contention_aligned       8     0      0       0      0     0          0
io_clean               io        container_mean           8     0      0       0      0     0          0
io_clean               io        contention_aligned       8     0      0       0      0     0          0
throttle_clean         throttle  container_mean           8     0      0       0      0     0          0
throttle_clean         throttle  contention_aligned       8     0      0       0      0     0          0
cpu_with_migration     cpu       container_mean           7     0      0       1      0     0          1
cpu_with_migration     cpu       contention_aligned       6     2      0       0      0     0          0
cpu_clock_jump         cpu       container_mean           8     0      0       0      0     0          0
cpu_clock_jump         cpu       contention_aligned       8     0      0       0      0     0          0
io_clock_drift         io        container_mean           8     0      0       0      0     0          0
io_clock_drift         io        contention_aligned       8     0      0       0      0     0          0
throttle_mix           throttle  container_mean           7     0      0       1      0     0          1
throttle_mix           throttle  contention_aligned       6     2      0       0      0     0          0
healthy_reset_migration none     container_mean           0     0      0       0      0     0          0
healthy_reset_migration none     contention_aligned       0     2      0       0      0     0          0
cpu_migration_split    cpu       container_mean           6     0      0       2      0     0          2
cpu_migration_split    cpu       contention_aligned       5     3      0       0      0     0          0
healthy                none      container_mean           0     0      0       0      0     0          0
healthy                none      contention_aligned       0     0      0       0      0     0          0

TOTAL misjudgements: container_mean=4  contention_aligned=0
```

Both strategies are perfect on clean, single-bottleneck workloads
(`*_clean`) and on pure clock faults — those never needed topology
awareness. The misjudgements appear exactly where the aggregate is
contaminated:

- `cpu_migration_split` — the naive strategy **misses** the two windows that
  straddle the migration and the reset (it reports "no signal" because the
  divided aggregate no longer clears threshold); the aligned strategy keeps
  `cpu` among its two hypotheses in every contaminated window, so its
  cause-vs-pair map loses nothing.
- `cpu_with_migration` / `throttle_mix` — same window; naive reports
  "missed", aligned reports a pair that contains the truth.
- `healthy_reset_migration` — no bottleneck at all. Both strategies stay quiet;
  the aligned strategy's contaminated window is flat, so it does **not**
  manufacture a pair just because the aggregate moved. (It would only keep a
  pair there if some channel were actually elevated.)

## Which span can decide, which span can only hold two hypotheses

`python3 -m opsan.cli answer` reports, per scenario, how many windows name a
single cause, how many keep a pair, and — crucially — whether the true cause
survived inside every pair window that overlapped the real bottleneck:

```
scenario               truth     cause_wins  pair_wins  quiet truth_in_pair
cpu_migration_split    cpu                5          3     12           3/3
throttle_mix           throttle           6          2     12           2/2
cpu_with_migration     cpu                6          2     12           2/2
cpu_clock_jump         cpu                8          0     12           0/0
io_clock_drift         io                 8          0     12           0/0
healthy_reset_migration none               0          1     13           0/0
```

The boundary map for a migration+reset case is explicit about *why* a window
stopped short of a single cause:

```
$ python3 -m opsan.cli segments cpu_migration_split --strategy contention_aligned
windows where a single cause is defensible: 5
  [180.0-240.0] host-a  cause=cpu      (single discriminating signature)
  [180.0-240.0] host-b  cause=cpu      (single discriminating signature)
  [300.0-360.0] host-a  cause=cpu      (single discriminating signature)
  ...
windows where only two hypotheses survive:  3
  [240.0-300.0] host-a  hypotheses=cpu|throttle  (aggregate spans migration/reset: attribution ambiguous)
  [240.0-300.0] host-b  hypotheses=cpu|io        (aggregate spans migration/reset: attribution ambiguous)
  [360.0-420.0] host-b  hypotheses=cpu|throttle  (aggregate spans migration/reset: attribution ambiguous)
```

## Ground truth and how "misjudged" is counted

Each simulated scenario injects exactly one bottleneck class over a declared
window (`opsan/synth.py`). Metrics accumulate **per container** and are then
summed over containers currently resident on a host — the faithful model of a
host exporter, which is what produces the migration drop and the reset step.
Scoring counts:

- `wrong_cause` — claimed a single cause that is not the truth
- `missed` — truth active but the window claimed nothing
- `false_alarm` — truth quiet but a cause was claimed
- `pair_excludes` — kept two hypotheses and neither is the truth
- `right` / `pair_ok` — correctly named the cause / kept the truth in the pair

## Layout

```
opsan/
  model.py      Sample / Stream, counter deltas (reset-aware), clock audit
  residency.py  container placement timeline, migration vs reset attribution
  synth.py      per-container simulator with known ground truth
  analyze.py    windowing, per-segment baselines, classifier, two strategies, segments
  scenarios.py  the validation suite (clean, migration, clock, reset, mixed)
  cli.py        suite / answer / segments / run
tests/          unittest suite (model + analysis + strategy comparison)
```

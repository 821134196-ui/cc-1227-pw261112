"""Windowed feature extraction, classification, and verdict segmentation.

Two aggregation strategies are supported because they are the experiment:

``container_mean``
    Normalise every host window by the container count resident at the
    window midpoint, i.e. assume load is uniformly spread over containers.
    This is what a naive dashboard does when metrics arrive host-aggregated
    and the per-container truth is unavailable.

``contention_aligned``
    Detect spans where a resource is actually contended, and only attribute
    a cause inside such spans, using the host aggregate directly against a
    local baseline.  This avoids dividing a migration-contaminated aggregate
    by a container count that changed inside the window.

The classifier never claims more than the data supports.  A window whose
clock fixes are large enough to corrupt the denominator, or whose aggregate
increment spans a migration or reset, cannot pin one cause: it is downgraded
to two hypotheses.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field
from typing import Iterable, Sequence

from .model import Sample, Stream
from .residency import Residency, attribute_host_deltas, HostDelta

METRICS = ("cpu_wait", "device_bytes", "device_queue", "throttle_us")
RESOURCE = ("wait", "queue", "throttle")
CAUSES = ("cpu", "io", "throttle")


@dataclass
class Window:
    host: str
    start_mono: float
    end_mono: float
    start_wall: float
    end_wall: float
    rates: dict[str, float] = field(default_factory=dict)
    n_containers: int = 0
    trusted: bool = True
    contaminated: bool = False
    migration_delta: int = 0  # net containers gained (+) or lost (-)
    reason: str = ""


@dataclass
class Verdict:
    window: Window
    kind: str  # "cause" | "pair" | "none" | "unknown"
    cause: str | None
    alternatives: list[str] = field(default_factory=list)
    score: dict[str, float] = field(default_factory=dict)
    reason: str = ""

    @property
    def claims_cause(self) -> bool:
        return self.kind in ("cause",)


def _rate_over(stream: Stream, start_mono: float, end_mono: float) -> tuple[float, float]:
    """Sum increments whose midpoint lies in the window; return (value, dt)."""
    total = 0.0
    dt = 0.0
    for d in stream.deltas:
        mid = (d.a.mono + d.b.mono) * 0.5
        if start_mono <= mid < end_mono and not d.reset:
            total += d.value
            dt += d.dt
    return total, dt


def build_windows(
    streams: dict[str, Stream],
    residency: Residency,
    width: float = 60.0,
) -> list[Window]:
    """Uniform windows on the monotonic clock, one row per host."""
    lo = min(s.samples[0].mono for s in streams.values() if s.samples)
    hi = max(s.samples[-1].mono for s in streams.values() if s.samples)
    hosts = sorted({k.split("/")[0] for k in streams})

    windows: list[Window] = []
    t = lo
    while t + width <= hi + 1e-9:
        for h in hosts:
            rates: dict[str, float] = {}
            contaminated = False
            trusted = True
            mig_in = 0
            mig_out = 0
            for metric in METRICS:
                key = f"{h}/{metric}"
                stream = streams.get(key)
                if stream is None:
                    continue
                val, dt = _rate_over(stream, t, t + width)
                rates[metric] = val / dt if dt > 0 else 0.0
                if not stream.clock.window_is_trusted(t, t + width):
                    trusted = False
                for hd in attribute_host_deltas(h, stream.deltas, residency):
                    if hd.start < t + width and hd.end > t:
                        if hd.reset:
                            contaminated = True
                        mig_out += len(hd.migrations_out)
                        mig_in += len(hd.migrations_in)
            if mig_in or mig_out:
                contaminated = True
            mid = t + width / 2
            n = len(residency.containers_on(h, mid))
            # wall stamps for reporting only; rates divide by the monotonic dt
            first = streams.get(f"{h}/{METRICS[0]}")
            sw = _wall_at(first, t) if first else t
            ew = _wall_at(first, t + width) if first else t + width
            windows.append(
                Window(h, t, t + width, sw, ew, rates, n, trusted, contaminated,
                       migration_delta=mig_in - mig_out)
            )
        t += width
    return windows


def _wall_at(stream: Stream, mono: float) -> float:
    """Interpolate wall time at a monotonic instant."""
    sams = stream.samples
    for a, b in zip(sams, sams[1:]):
        if a.mono <= mono <= b.mono:
            if b.mono == a.mono:
                return a.wall
            frac = (mono - a.mono) / (b.mono - a.mono)
            return a.wall + frac * (b.wall - a.wall)
    if mono <= sams[0].mono:
        return sams[0].wall
    return sams[-1].wall + (mono - sams[-1].mono)


def baselines(
    windows: Sequence[Window],
    strategy: str,
    residency: Residency | None = None,
) -> dict[str, dict[str, float]]:
    """Per-host baseline of each rate.

    The two strategies deliberately baseline differently, because that *is*
    the mistake under test.

    ``container_mean``
        A single global median per host, then normalised by the container
        count resident at each window.  This is what a dashboard does when
        it only has host aggregates: one "typical per-container load" number
        for the whole run.  A migration changes the container count *and* the
        host aggregate, so the same physical work is divided by different
        denominators before and after -> a spurious level shift.

    ``contention_aligned``
        One median per *constant-membership segment*, taken on the raw host
        aggregate, and compared only within that segment.  The denominator
        never changes inside a comparison, so a migration cannot masquerade
        as a demand change.
    """
    out: dict[str, dict[str, float]] = {}
    for h in sorted({w.host for w in windows}):
        rows = [w for w in windows if w.host == h]
        out[h] = {}
        if strategy == "container_mean":
            clean = [r for r in rows if r.trusted and not r.contaminated]
            basis = clean or rows
            out[h]["*"] = {}
            for metric in METRICS:
                vals = [r.rates.get(metric, 0.0) / max(r.n_containers, 1) for r in basis]
                med = statistics.median(vals) if vals else 0.0
                out[h]["*"][metric] = med if med > 0 else 1e-9
            continue
        for w in rows:
            seg = _segment_rows(rows, w, residency)
            clean = [r for r in seg if r.trusted and not r.contaminated]
            basis = clean or seg
            key = _segment_key(w, residency)
            if key not in out[h]:
                out[h][key] = {}
                for metric in METRICS:
                    vals = [r.rates.get(metric, 0.0) for r in basis]
                    med = statistics.median(vals) if vals else 0.0
                    out[h][key][metric] = med if med > 0 else 1e-9
        if not out[h]:
            out[h]["*"] = {m: 1e-9 for m in METRICS}
    return out


def _baseline_key(w: Window, strategy: str, residency: Residency | None) -> str:
    return "*" if strategy == "container_mean" else _segment_key(w, residency)


def _segment_key(w: Window, residency: Residency | None) -> str:
    if residency is None:
        return "*"
    mid = (w.start_mono + w.end_mono) / 2
    members = residency.containers_on(w.host, mid)
    if not members:
        return "*"
    return ",".join(sorted(members))


def _segment_rows(rows: Sequence[Window], w: Window, residency: Residency | None) -> list[Window]:
    if residency is None:
        return list(rows)
    key = _segment_key(w, residency)
    return [r for r in rows if _segment_key(r, residency) == key]


def _ratios(w: Window, base: dict[str, float], strategy: str) -> dict[str, float]:
    r: dict[str, float] = {}
    for metric in METRICS:
        v = w.rates.get(metric, 0.0)
        if strategy == "container_mean":
            v /= max(w.n_containers, 1)
        r[metric] = v / base[metric]
    return r


def classify(
    w: Window,
    ratios: dict[str, float],
    strategy: str,
    wait_bias: dict[str, float] | None = None,
    *,
    drop_side_effect: bool = False,
    gate: bool = True,
) -> Verdict:
    """Map a window's normalised ratios to a verdict.

    ``drop_side_effect`` marks a window whose *bytes* ratio is depressed
    because the host aggregate lost containers mid-window, not because the
    device slowed.  In that case a low ``device_bytes`` must not be read as
    the io signature; only the queue signal may speak.

    ``gate=False`` bypasses the confidence downgrade.  This is what the
    naive strategy does: it reads a single elevated channel and names a
    cause even when the window spans a migration, a reset, or a clock fault.
    That is precisely the failure this experiment measures.
    """
    wait_bias = wait_bias or {}
    hi = 1.6
    r_wait = ratios["cpu_wait"]
    r_bytes = ratios["device_bytes"]
    r_queue = ratios["device_queue"]
    r_thr = ratios["throttle_us"]
    score = {"cpu": r_wait, "io": r_queue, "throttle": r_thr}

    r_pause = 1.0 if drop_side_effect else r_bytes
    sig = {
        "cpu": r_wait > hi and r_queue < 1.5 and r_thr < 1.4,
        "io": r_queue > hi and r_pause < 0.85,
        "throttle": r_thr > hi and r_queue < 1.5 and r_wait < 2.2,
    }
    active = [c for c in CAUSES if sig[c]]

    # The clock and the residency timeline gate *confidence*, not the score.
    gated = gate and ((not w.trusted) or w.contaminated)
    gate_reason = ""
    if not w.trusted:
        gate_reason = "clock fix overlaps window: denominator unreliable"
    elif w.contaminated:
        gate_reason = "aggregate spans migration/reset: attribution ambiguous"

    if len(active) == 1 and not gated:
        return Verdict(w, "cause", active[0], [], score, "single discriminating signature")
    if len(active) >= 2:
        ranked = sorted(active, key=lambda c: score[c], reverse=True)
        return Verdict(
            w, "pair", None, ranked[:2], score,
            "competing signatures: " + " vs ".join(ranked[:2]),
        )
    if len(active) == 1 and gated:
        # one signature fits, but the window cannot rule out its natural rival
        rival = _rival(active[0], ratios)
        return Verdict(w, "pair", None, [active[0], rival], score, gate_reason)
    if gated:
        # no clean signature, but the window is still not trustworthy.  Only
        # keep two hypotheses if *some* channel is actually elevated; a
        # contaminated window with flat readings is genuinely quiet, and
        # inventing a pair there would manufacture uncertainty.
        ranked = sorted(CAUSES, key=lambda c: score[c], reverse=True)
        if score[ranked[0]] > 1.4:
            return Verdict(w, "pair", None, ranked[:2], score, gate_reason)
        return Verdict(w, "none", None, [], score, "flat despite contamination")
    return Verdict(w, "none", None, [], score, "no resource above threshold")


def _rival(cause: str, ratios: dict[str, float]) -> str:
    """The hypothesis most easily confused with ``cause`` under poor evidence.

    cpu waits and io waits both raise cpu_wait; a throttled cgroup also
    shows wait but not queue growth.  Pick the second-most-elevated signal.
    """
    pairs = {"cpu": ("io", "throttle"), "io": ("cpu", "throttle"), "throttle": ("cpu", "io")}
    opts = pairs[cause]
    return max(opts, key=lambda c: {"cpu": ratios["cpu_wait"], "io": ratios["device_queue"],
                                    "throttle": ratios["throttle_us"]}[c])


def analyse(
    streams: dict[str, Stream],
    residency: Residency,
    width: float = 60.0,
    strategy: str = "contention_aligned",
) -> list[Verdict]:
    windows = build_windows(streams, residency, width=width)
    base = baselines(windows, strategy, residency)
    out = []
    for w in windows:
        ratios = _ratios(w, base[w.host][_baseline_key(w, strategy, residency)], strategy)
        # The naive strategy trusts the container-mean reading unconditionally;
        # the aligned strategy only downgrades when its own evidence is weak.
        use_gate = strategy == "contention_aligned"
        drop_side = use_gate and w.migration_delta < 0
        out.append(classify(w, ratios, strategy, drop_side_effect=drop_side, gate=use_gate))
    return out


# --------------------------------------------------------------------------
# contention spans and the aligned strategy
# --------------------------------------------------------------------------


@dataclass
class Span:
    host: str
    start: float
    end: float


def contention_spans(verdicts: Sequence[Verdict], min_run: int = 2) -> list[Span]:
    """Contiguous windows where any resource ratio is elevated.

    Used by the aligned strategy to avoid cutting a window across the
    boundary between a quiet and a contended state, which is exactly where
    the container-mean strategy dilutes its signal.
    """
    spans: list[Span] = []
    by_host: dict[str, list[Verdict]] = {}
    for v in verdicts:
        by_host.setdefault(v.window.host, []).append(v)
    for host, vs in by_host.items():
        run: list[Verdict] = []
        for v in vs:
            elevated = v.kind in ("cause", "pair")
            if elevated:
                run.append(v)
                continue
            _flush(host, run, spans, min_run)
            run = []
        _flush(host, run, spans, min_run)
    return sorted(spans, key=lambda s: (s.host, s.start))


def _flush(host: str, run: list[Verdict], spans: list[Span], min_run: int) -> None:
    if len(run) >= min_run:
        spans.append(Span(host, run[0].window.start_mono, run[-1].window.end_mono))


def score(
    verdicts: Sequence[Verdict],
    truth_start: float,
    truth_end: float,
    truth_cause: str,
) -> dict[str, int]:
    """Count misjudgements against the known bottleneck.

    ``wrong_cause``   a single cause was claimed and it is not the truth
    ``missed``        truth is active but the window claimed no cause
    ``false_alarm``   no truth active but a cause was claimed
    ``pair_excludes`` two hypotheses were held and neither is the truth
    ``right``         a single correct cause was claimed inside the truth window
    """
    counts = {k: 0 for k in ("wrong_cause", "missed", "false_alarm", "pair_excludes", "right", "pair_ok")}
    for v in verdicts:
        inside = v.window.start_mono < truth_end and v.window.end_mono > truth_start
        if v.kind == "cause":
            if inside and v.cause == truth_cause:
                counts["right"] += 1
            elif not inside and truth_cause == "none":
                # a cause claimed outside a none-window is a false alarm
                counts["false_alarm"] += 1
            elif not inside:
                counts["false_alarm"] += 1
            else:
                counts["wrong_cause"] += 1
        elif v.kind == "pair":
            if inside and truth_cause in v.alternatives:
                counts["pair_ok"] += 1
            elif not inside and truth_cause == "none":
                counts["pair_ok"] += 1  # holding two rivals over a quiet window is honest
            else:
                counts["pair_excludes"] += 1
        else:  # none / unknown
            if inside and truth_cause != "none":
                counts["missed"] += 1
    return counts


def misjudgements(counts: dict[str, int]) -> int:
    return counts["wrong_cause"] + counts["missed"] + counts["false_alarm"] + counts["pair_excludes"]


# --------------------------------------------------------------------------
# segment report
# --------------------------------------------------------------------------


@dataclass
class Segment:
    host: str
    start_wall: float
    end_wall: float
    kind: str  # "cause" | "pair"
    cause: str | None
    alternatives: list[str]
    reason: str

    def describe(self) -> str:
        if self.kind == "cause":
            head = f"cause={self.cause}"
        else:
            head = "hypotheses=" + "|".join(self.alternatives)
        return (
            f"[{self.start_wall:7.1f}-{self.end_wall:7.1f}] {self.host:7s} "
            f"{head:28s} ({self.reason})"
        )


def segments(verdicts: Sequence[Verdict]) -> list[Segment]:
    """Merge consecutive same-host windows of the same verdict into segments."""
    out: list[Segment] = []
    run: list[Verdict] = []

    def flush() -> None:
        if not run:
            return
        head = run[0]
        out.append(
            Segment(
                host=head.window.host,
                start_wall=head.window.start_wall,
                end_wall=run[-1].window.end_wall,
                kind=head.kind,
                cause=head.cause,
                alternatives=list(head.alternatives),
                reason=head.reason,
            )
        )

    for v in verdicts:
        if v.kind in ("none", "unknown"):
            flush()
            run = []
            continue
        if run and (
            run[-1].window.host != v.window.host
            or run[-1].kind != v.kind
            or run[-1].cause != v.cause
            or run[-1].alternatives != v.alternatives
        ):
            flush()
            run = []
        run.append(v)
    flush()
    return out

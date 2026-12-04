"""Data model: scrape streams, counter deltas, and the sampling clock.

Everything downstream works on :class:`Sample` objects that carry three
timestamps:

``wall``    wall-clock time reported by the collector (may jump backwards
            under NTP correction),
``mono``    monotonic time reported by the collector — the only clock safe
            to divide by,
``interval`` the collector's declared scrape period in seconds.

Host-scraped counters are cumulative.  A container that migrates between
hosts makes the per-host aggregate drop even though nothing was released;
a cgroup that is re-created (or a host that reboots) makes the counter
restart at zero.  :func:`deltas` distinguishes the two so that a migration
is not silently booked as negative throughput.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Sequence


# --------------------------------------------------------------------------
# clock
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class ClockFix:
    """A correction applied to the sampling clock over a window."""

    start: float
    end: float
    kind: str  # "jump" | "stall" | "drift"
    magnitude: float  # seconds; sign follows wall clock

    def contains(self, t: float) -> bool:
        return self.start <= t <= self.end


@dataclass
class ClockReport:
    """Result of auditing the sampling clock of one stream."""

    monotonic_span: float
    wall_span: float
    fixes: list[ClockFix] = field(default_factory=list)
    max_gap: float = 0.0
    median_gap: float = 0.0

    @property
    def skew(self) -> float:
        """Wall-clock span minus monotonic span, in seconds."""
        return self.wall_span - self.monotonic_span

    @property
    def clean(self) -> bool:
        return not self.fixes and abs(self.skew) < 0.5

    def window_is_trusted(self, start: float, end: float, tolerance: float = 0.35) -> bool:
        """True when this window's *rate denominator* is trustworthy.

        Only ``stall`` fixes damage the denominator: they hide work.  A
        ``jump`` or ``drift`` changes wall alignment but leaves monotonic
        rate arithmetic intact, so it does not disqualify a window on its own.
        """
        span = end - start
        if span <= 0:
            return False
        if self.max_gap > max(3 * span, 1.0):
            return False
        covered = 0.0
        for fix in fault_kinds_affecting_rates(self.fixes):
            lo, hi = max(fix.start, start), min(fix.end, end)
            if hi > lo:
                covered += hi - lo
        return covered <= tolerance * span


def audit_clock(samples: Sequence["Sample"]) -> ClockReport:
    """Audit wall vs monotonic timestamps of a stream.

    Three fault shapes are separated because they degrade evidence
    differently:

    ``jump``   a single-interval step in wall time that monotonic time does
               not share (NTP correction).  Counter *rates* stay valid on the
               monotonic clock; what breaks is alignment between wall-stamped
               external events and counter windows.
    ``drift``  sustained per-interval skew across several consecutive
               scrapes.  Wall time diverges gradually.  Harmless to rates,
               but wall-stamped spans must be re-aligned.
    ``stall``  a monotonic gap far larger than the declared interval: the
               collector missed scrapes, so the interval contains uncounted
               work and every rate over it is a lower bound.
    """
    if not samples:
        return ClockReport(0.0, 0.0)

    gaps: list[float] = []
    skews: list[tuple[int, float]] = []  # (index, dw - dm)
    for i, (prev, cur) in enumerate(zip(samples, samples[1:])):
        dm = cur.mono - prev.mono
        dw = cur.wall - prev.wall
        gaps.append(dm)
        skews.append((i, dw - dm))

    fixes: list[ClockFix] = []

    # stalls first: a gap >> interval means missed scrapes
    for (i, _), prev, cur in zip(skews, samples, samples[1:]):
        dm = cur.mono - prev.mono
        if dm > max(3.0 * cur.interval, 2.0 * prev.interval):
            fixes.append(ClockFix(prev.wall, cur.wall, "stall", dm - cur.interval))

    # group consecutive skewed intervals into runs -> jump (run==1) vs drift
    bad = [i for i, s in skews if abs(s) > 0.5]
    run = 0
    for k, i in enumerate(bad):
        prev = samples[i]
        cur = samples[i + 1]
        if k + 1 < len(bad) and bad[k + 1] == i + 1:
            run += 1
        else:
            if run >= 2:  # three or more consecutive: a drift
                start = samples[bad[k - run] ].wall
                total = sum(s for _, s in skews[bad[k - run]: i + 1])
                fixes.append(ClockFix(start, cur.wall, "drift", total))
            else:  # isolated step: a jump
                fixes.append(ClockFix(prev.wall, cur.wall, "jump", skews[i][1]))
            run = 0

    gaps.sort()
    median = gaps[len(gaps) // 2] if gaps else 0.0
    return ClockReport(
        monotonic_span=samples[-1].mono - samples[0].mono,
        wall_span=samples[-1].wall - samples[0].wall,
        fixes=fixes,
        max_gap=max(gaps) if gaps else 0.0,
        median_gap=median,
    )


def fault_kinds_affecting_rates(fixes: Sequence[ClockFix]) -> list[ClockFix]:
    """Fixes that corrupt a rate denominator, as opposed to mere alignment."""
    return [f for f in fixes if f.kind == "stall"]


# --------------------------------------------------------------------------
# samples and streams
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Sample:
    """One scalar counter reading with its sampling clock."""

    wall: float
    mono: float
    value: float
    interval: float = 15.0

    def dt(self, other: "Sample") -> float:
        """Monotonic seconds elapsed from ``self`` to ``other``."""
        return other.mono - self.mono


@dataclass(frozen=True)
class Delta:
    """A counter increment attributed to the half-open window (a, b]."""

    a: Sample
    b: Sample
    value: float  # counter increment, always >= 0
    reset: bool = False  # counter went backwards; increment was reconstructed
    migrated: bool = False  # increment spans a residency boundary

    @property
    def dt(self) -> float:
        return self.b.mono - self.a.mono

    @property
    def rate(self) -> float:
        return self.value / self.dt if self.dt > 0 else 0.0

    @property
    def start(self) -> float:
        return self.a.wall

    @property
    def end(self) -> float:
        return self.b.wall


def deltas(samples: Sequence[Sample]) -> list[Delta]:
    """Turn an ascending counter stream into non-negative increments.

    A backwards step is treated as a counter reset.  The increment for that
    interval is unavailable, so the pair is emitted with the previous
    interval's rate as a best-effort reconstruction and ``reset=True``; the
    caller decides whether to use it.  This is deliberately explicit rather
    than silently clamping to zero, because clamping to zero manufactures
    a fake trough in every downstream rate.
    """
    if len(samples) < 2:
        return []
    ordered = sorted(samples, key=lambda s: s.mono)
    out: list[Delta] = []
    last_rate: float | None = None
    for a, b in zip(ordered, ordered[1:]):
        raw = b.value - a.value
        if raw < 0:
            # backward step: carry the last reliable rate across the gap so the
            # window keeps a plausible magnitude, and mark it as untrustworthy.
            value = last_rate * (b.mono - a.mono) if last_rate is not None else 0.0
            d = Delta(a=a, b=b, value=value, reset=True)
        else:
            d = Delta(a=a, b=b, value=raw, reset=False)
        if d.dt > 0:
            last_rate = d.value / d.dt
        out.append(d)
    return out


@dataclass
class Stream:
    """A named counter scraped at host level, plus its clock audit."""

    name: str
    samples: list[Sample]
    unit: str = "count"

    def __post_init__(self) -> None:
        self.samples.sort(key=lambda s: s.mono)
        self.clock = audit_clock(self.samples)
        self._deltas: list[Delta] | None = None

    @property
    def deltas(self) -> list[Delta]:
        if self._deltas is None:
            self._deltas = deltas(self.samples)
        return self._deltas

    def value_at(self, t: float, clock: str = "wall") -> float:
        """Last counter reading at or before ``t`` (zero-order hold)."""
        best = None
        for s in self.samples:
            stamp = s.wall if clock == "wall" else s.mono
            if stamp <= t:
                best = s
            else:
                break
        return best.value if best is not None else 0.0

    def covered(self) -> tuple[float, float]:
        if not self.samples:
            return (0.0, 0.0)
        return (self.samples[0].wall, self.samples[-1].wall)

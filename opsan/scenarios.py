"""The validation suite: scenarios with known bottlenecks.

Each entry is designed so that one bottleneck class is *diagnosable* and
another is deliberately ambiguous, which lets us state which spans can name
a cause and which only support two hypotheses.
"""

from __future__ import annotations

from .synth import Scenario

SCENARIOS = [
    # clean, no migration, no clock fault: cpu cause should be unmistakable
    Scenario(
        name="cpu_clean",
        bottleneck="cpu",
        start=180.0,
        end=420.0,
        seed=1,
    ),
    # io bottleneck clean: should be distinguishable from cpu via queue
    Scenario(
        name="io_clean",
        bottleneck="io",
        start=180.0,
        end=420.0,
        seed=2,
    ),
    # cgroup throttle clean
    Scenario(
        name="throttle_clean",
        bottleneck="throttle",
        start=180.0,
        end=420.0,
        seed=3,
    ),
    # cpu bottleneck but a container migrates out mid-window: aggregate drops,
    # naive per-container normalisation collapses -> must fall back to a pair
    Scenario(
        name="cpu_with_migration",
        bottleneck="cpu",
        start=180.0,
        end=420.0,
        moves=[("host-a-c3", "host-a", "host-b", 300.0)],
        seed=4,
    ),
    # cpu bottleneck buried under an NTP jump: denominator untrustworthy
    Scenario(
        name="cpu_clock_jump",
        bottleneck="cpu",
        start=180.0,
        end=420.0,
        clock_faults=[("jump", 300.0, 300.0, 25.0)],
        seed=5,
    ),
    # io bottleneck with progressive clock divergence across the whole window
    Scenario(
        name="io_clock_drift",
        bottleneck="io",
        start=180.0,
        end=420.0,
        clock_faults=[("slow", 150.0, 480.0, 0.08)],
        seed=6,
    ),
    # throttle bottleneck with a migration *and* a reset
    Scenario(
        name="throttle_mix",
        bottleneck="throttle",
        start=180.0,
        end=420.0,
        moves=[("host-a-c2", "host-a", "host-b", 260.0)],
        seed=7,
    ),
    # healthy host hit by a mid-run migration *and* a counter reset, with no
    # bottleneck at all.  The aggregate falls twice; a naive reader books the
    # drop as released work or as a device stall, and invents a cause.
    Scenario(
        name="healthy_reset_migration",
        bottleneck="none",
        start=0.0,
        end=0.0,
        moves=[("host-a-c1", "host-a", "host-b", 300.0)],
        resets=[("host-a", 300.0)],
        seed=9,
    ),
    # cpu bottleneck whose diagnosis is only possible outside the two
    # contaminating windows -> the canonical "cause here, pair there" case
    Scenario(
        name="cpu_migration_split",
        bottleneck="cpu",
        start=180.0,
        end=420.0,
        moves=[("host-a-c3", "host-a", "host-b", 300.0)],
        resets=[("host-b", 420.0)],
        seed=10,
    ),
    # healthy control
    Scenario(
        name="healthy",
        bottleneck="none",
        start=0.0,
        end=0.0,
        seed=8,
    ),
]


def get(name: str) -> Scenario:
    for s in SCENARIOS:
        if s.name == name:
            return s
    raise KeyError(name)

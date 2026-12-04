"""Synthetic workload generator with a known ground truth.

Each scenario has exactly one injected bottleneck class, active over a
declared window, plus optional sampling-clock faults and topology events.
The generator emits the same four host-scraped series the analyser consumes:

``cpu_wait``      cumulative seconds a container is runnable but not on CPU
``device_bytes``  cumulative bytes completed on the container's device
``device_queue``  cumulative queue-depth-seconds (saturation proxy)
``throttle_us``   cumulative cgroup throttled microseconds

Metrics are accumulated **per container** and then summed over the
containers currently resident on a host.  That is the faithful model of how
a host exporter works, and it is the source of the two artefacts the
analyser must survive:

* when a container migrates, its entire accumulated total leaves one host
  and joins another -> a large *backward* step on the source host and a
  large *forward* step on the destination, with no change in real work;
* when a host resets (reboot / cgroup re-create), the aggregate restarts
  near zero -> a backward step indistinguishable from a migration *by
  value alone*.  Only the residency timeline tells them apart.

Because the bottleneck class and window are written to the truth file,
every downstream verdict can be scored rather than eyeballed.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import asdict, dataclass, field

from .model import Sample
from .residency import Move, Residency


BOTTLENECKS = ("cpu", "io", "throttle", "none")
_METRICS = ("cpu_wait", "device_bytes", "device_queue", "throttle_us")


@dataclass
class Scenario:
    name: str
    bottleneck: str
    start: float
    end: float
    duration: float = 600.0
    interval: float = 15.0
    hosts: tuple[str, ...] = ("host-a", "host-b")
    containers_per_host: int = 4
    moves: list[tuple[str, str, str, float]] = field(default_factory=list)
    resets: list[tuple[str, float]] = field(default_factory=list)
    # (kind, from, to, magnitude); kind in {"jump","slow"}
    clock_faults: list[tuple[str, float, float, float]] = field(default_factory=list)
    seed: int = 0


@dataclass
class Series:
    scenario: Scenario
    streams: dict[str, list[Sample]]  # keyed "<host>/<metric>"
    residency: Residency

    def truth(self) -> dict:
        return {
            "scenario": self.scenario.name,
            "bottleneck": self.scenario.bottleneck,
            "window": [self.scenario.start, self.scenario.end],
            "clock_faults": self.scenario.clock_faults,
            "moves": self.scenario.moves,
            "resets": self.scenario.resets,
        }


def _in_window(t: float, start: float, end: float) -> bool:
    return start <= t <= end


def generate(sc: Scenario) -> Series:
    rng = random.Random(sc.seed)

    containers: list[str] = []
    initial: dict[str, str] = {}
    for host in sc.hosts:
        for j in range(sc.containers_per_host):
            c = f"{host}-c{j}"
            containers.append(c)
            initial[c] = host

    moves = [Move(c, hf, ht, at, at) for (c, hf, ht, at) in sc.moves for _ in [0]]
    for c, hf, _ht, _at in sc.moves:
        initial.setdefault(c, hf)
    residency = Residency(initial=dict(initial), moves=sorted(moves, key=lambda m: m.at_wall))

    prof = {}
    for c in containers:
        prof[c] = {
            "base_wait": rng.uniform(0.02, 0.05),
            "base_bytes": rng.uniform(4.0, 6.0) * 1e6,
            "base_queue": rng.uniform(0.05, 0.12),
            "base_throttle": rng.uniform(0.0, 0.02),
            "phase": rng.uniform(0, 6.28),
        }

    cum = {c: {m: 0.0 for m in _METRICS} for c in containers}
    offset = {h: 0.0 for h in sc.hosts}
    streams: dict[str, list[Sample]] = {}
    resets_by_host: dict[str, list[float]] = {h: [] for h in sc.hosts}
    for h, t in sc.resets:
        resets_by_host.setdefault(h, []).append(t)

    steps = int(round(sc.duration / sc.interval)) + 1

    for k in range(steps):
        t = k * sc.interval
        mono = t

        wall = t
        for kind, f0, f1, mag in sc.clock_faults:
            if kind == "jump" and t > f0:
                wall = t + mag
            elif kind == "slow" and t > f0:
                # clock runs slow from f0 onward: continuous divergence
                wall = t - mag * (t - f0)

        if k > 0:
            # work accrued over the interval ending at t, evaluated at its midpoint
            mid = t - sc.interval / 2
            membership = {h: set() for h in sc.hosts}
            for c in containers:
                h = residency.host_at(c, mid)
                if h in membership:
                    membership[h].add(c)
            for c in containers:
                p = prof[c]
                active = _in_window(mid, sc.start, sc.end)
                wave = 1.0 + 0.12 * math.sin(p["phase"] + mid / 40.0)

                wait_s = p["base_wait"] * wave
                bytes_s = p["base_bytes"] * wave * sc.interval
                queue_s = p["base_queue"] * wave * sc.interval
                thr_s = p["base_throttle"] * sc.interval

                if active:
                    b = sc.bottleneck
                    if b == "cpu":
                        wait_s += 0.35 * sc.interval
                        bytes_s *= 0.55
                    elif b == "io":
                        queue_s += 0.9 * sc.interval
                        bytes_s *= 0.35
                        wait_s += 0.12 * sc.interval
                    elif b == "throttle":
                        thr_s += 0.45 * sc.interval
                        bytes_s *= 0.7

                wait_s *= rng.uniform(0.95, 1.05)
                bytes_s *= rng.uniform(0.97, 1.03)
                queue_s *= rng.uniform(0.95, 1.05)
                thr_s *= rng.uniform(0.97, 1.03)

                cum[c]["cpu_wait"] += wait_s
                cum[c]["device_bytes"] += bytes_s
                cum[c]["device_queue"] += queue_s
                cum[c]["throttle_us"] += thr_s

        # topology events take effect at this scrape
        membership_now = {h: set() for h in sc.hosts}
        for c in containers:
            h = residency.host_at(c, t)
            if h in membership_now:
                membership_now[h].add(c)

        for h, tr in resets_by_host.items():
            for rt in tr:
                if abs(rt - t) < 1e-9:
                    # counters restart: make the current aggregate ~0
                    offset[h] = -sum(cum[c]["cpu_wait"] for c in membership_now.get(h, ()))

        for h in sc.hosts:
            for m in _METRICS:
                total = offset[h] + sum(cum[c][m] for c in membership_now.get(h, ()))
                streams.setdefault(f"{h}/{m}", []).append(
                    Sample(wall=wall, mono=mono, value=total, interval=sc.interval)
                )

    return Series(scenario=sc, streams=streams, residency=residency)


def save(series: Series, path: str) -> None:
    payload = {
        "truth": series.truth(),
        "residency": {
            "initial": series.residency.initial,
            "moves": [asdict(m) for m in series.residency.moves],
        },
        "streams": {
            k: [{"wall": s.wall, "mono": s.mono, "value": s.value, "interval": s.interval}
                for s in v]
            for k, v in series.streams.items()
        },
    }
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=1)


def load(path: str) -> tuple[dict, dict[str, list[Sample]], Residency]:
    with open(path, encoding="utf-8") as fh:
        payload = json.load(fh)
    res = Residency(
        initial=payload["residency"]["initial"],
        moves=[Move(**m) for m in payload["residency"]["moves"]],
    )
    streams = {k: [Sample(**s) for s in v] for k, v in payload["streams"].items()}
    return payload["truth"], streams, res

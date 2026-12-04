"""Container residency and host-level aggregation.

Metrics arrive aggregated per host.  A container contributes to exactly one
host at a time and may move.  Two artefacts follow from that:

* **migration**: container ``c`` leaves host ``a`` and joins host ``b``.
  Host ``a``'s cumulative counter drops by ``c``'s contribution — a drop that
  is *not* released work, and must not be read as reduced load.
* **reset**: the counter itself restarts (cgroup re-created, host reboot).
  The drop is a loss of information, not a signal.

If these are confused, every migration looks like a throughput cliff and
every reset looks like a burst, and the analyser will "explain" both.
:class:`Residency` provides the per-container truth so the aggregate can be
re-attributed pointwise.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable


@dataclass(frozen=True)
class Move:
    container: str
    host_from: str
    host_to: str
    at_wall: float
    at_mono: float


@dataclass
class Residency:
    """Timeline of which host each container lived on."""

    moves: list[Move] = field(default_factory=list)
    initial: dict[str, str] = field(default_factory=dict)

    def host_at(self, container: str, t_wall: float) -> str | None:
        host = self.initial.get(container)
        for mv in self.moves:
            if mv.container != container:
                continue
            if mv.at_wall <= t_wall:
                host = mv.host_to
            else:
                break
        return host

    def containers_on(self, host: str, t_wall: float) -> set[str]:
        return {c for c in self.initial if self.host_at(c, t_wall) == host}

    def moves_between(self, start: float, end: float) -> list[Move]:
        return [m for m in self.moves if start < m.at_wall <= end]

    def hosts(self) -> set[str]:
        out = set(self.initial.values())
        out.update(m.host_from for m in self.moves)
        out.update(m.host_to for m in self.moves)
        return {h for h in out if h}

    def containers(self) -> set[str]:
        out = set(self.initial)
        out.update(m.container for m in self.moves)
        return out


@dataclass
class HostDelta:
    """One host's aggregate increment, annotated with what caused it."""

    host: str
    start: float
    end: float
    dt: float
    value: float
    migrations_out: list[Move] = field(default_factory=list)
    migrations_in: list[Move] = field(default_factory=list)
    reset: bool = False

    @property
    def rate(self) -> float:
        return self.value / self.dt if self.dt > 0 else 0.0

    @property
    def contaminated(self) -> bool:
        """True when the raw aggregate increment cannot be attributed cleanly."""
        return self.reset or bool(self.migrations_out) or bool(self.migrations_in)


def attribute_host_deltas(
    host: str,
    deltas: Iterable["object"],
    residency: Residency,
) -> list[HostDelta]:
    """Annotate a host's counter increments with migration / reset events.

    ``deltas`` is any iterable of :class:`~opsan.model.Delta`-shaped objects
    (``start``, ``end``, ``dt``, ``value``, ``reset``).
    """
    out: list[HostDelta] = []
    for d in deltas:
        outs = [m for m in residency.moves_between(d.start, d.end) if m.host_from == host]
        ins = [m for m in residency.moves_between(d.start, d.end) if m.host_to == host]
        out.append(
            HostDelta(
                host=host,
                start=d.start,
                end=d.end,
                dt=d.dt,
                value=d.value,
                migrations_out=outs,
                migrations_in=ins,
                reset=getattr(d, "reset", False),
            )
        )
    return out


def clean_windows(deltas: Iterable[HostDelta]) -> list[HostDelta]:
    """Windows whose aggregate increment is free of migration and reset noise."""
    return [d for d in deltas if not d.contaminated]


def split_history(host: str, residency: Residency) -> list[tuple[float, float, frozenset[str]]]:
    """Split a host's life into maximal intervals of constant membership."""
    moves = sorted(
        (m for m in residency.moves if m.host_from == host or m.host_to == host),
        key=lambda m: m.at_wall,
    )
    if not moves:
        return []
    start = moves[0].at_wall
    out: list[tuple[float, float, frozenset[str]]] = []
    cur_members = frozenset(residency.containers_on(host, start))
    seg_start = start
    for mv in moves:
        if mv.at_wall > seg_start:
            out.append((seg_start, mv.at_wall, cur_members))
        seg_start = mv.at_wall
        cur_members = frozenset(residency.containers_on(host, mv.at_wall))
    return out

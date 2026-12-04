"""opsan — container observability analyser.

Links four host-scraped signals that are usually analysed in isolation:

* CPU wait / steal (``cpu_wait``)
* device throughput and queue saturation (``device_*``)
* cgroup throttling (``throttle_*``)
* sampling clock behaviour (``clock_*``)

The point of the package is not to produce pretty dashboards.  It is to
answer a narrower, harder question:

    given only per-host aggregated counters, container migrations and
    counter resets, *which* windows of time carry enough evidence to name
    a root cause, and which windows only support two competing hypotheses?

Public entry points live in :mod:`opsan.analyze` and :mod:`opsan.cli`.
"""

__version__ = "0.1.0"

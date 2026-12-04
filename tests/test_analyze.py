"""Tests for residency, windowing, verdicts and the strategy comparison."""

import unittest

from opsan.analyze import (
    analyse,
    baselines,
    build_windows,
    classify,
    misjudgements,
    score,
    segments,
    Window,
)
from opsan.cli import run_scenario, streams_of
from opsan.residency import Move, Residency
from opsan.scenarios import get, SCENARIOS
from opsan.synth import generate


class ResidencyTests(unittest.TestCase):
    def test_host_at_switches_on_move(self):
        r = Residency(initial={"c": "a"}, moves=[Move("c", "a", "b", 100.0, 100.0)])
        self.assertEqual(r.host_at("c", 99.0), "a")
        self.assertEqual(r.host_at("c", 100.0), "b")
        self.assertEqual(r.host_at("c", 200.0), "b")

    def test_containers_on_after_move(self):
        r = Residency(
            initial={"c0": "a", "c1": "a", "c2": "b"},
            moves=[Move("c0", "a", "b", 50.0, 50.0)],
        )
        self.assertEqual(r.containers_on("a", 60.0), {"c1"})
        self.assertEqual(r.containers_on("b", 60.0), {"c0", "c2"})

    def test_migration_creates_backward_step_in_aggregate(self):
        series = generate(get("cpu_migration_split"))
        # host-a loses a container at t=300, so its raw counter must fall there
        keys = [k for k in series.streams if k.startswith("host-a/")]
        self.assertTrue(keys)
        for k in keys:
            sams = series.streams[k]
            steps = [b.value - a.value for a, b in zip(sams, sams[1:])]
            self.assertTrue(any(v < 0 for v in steps), f"{k} has no backward step")


class WindowTests(unittest.TestCase):
    def test_migration_window_is_flagged_contaminated(self):
        sc = get("cpu_with_migration")
        series = generate(sc)
        streams = streams_of(series)
        ws = build_windows(streams, series.residency, width=60.0)
        # the migration lands on a grid boundary at t=300; the backward step
        # is the delta [285,300], so the affected window is [240,300]
        hit = [w for w in ws if w.start_mono <= 285 and w.end_mono >= 300]
        self.assertTrue(hit)
        self.assertTrue(any(w.contaminated for w in hit))

    def test_clean_windows_are_not_contaminated(self):
        sc = get("cpu_clean")
        series = generate(sc)
        ws = build_windows(streams_of(series), series.residency, width=60.0)
        self.assertFalse(any(w.contaminated for w in ws))


class StrategyTests(unittest.TestCase):
    def test_aligned_beats_container_mean_on_contaminated_suite(self):
        totals = {"container_mean": 0, "contention_aligned": 0}
        for sc in SCENARIOS:
            for strat in totals:
                _, _, counts = run_scenario(sc, width=60.0, strategy=strat)
                totals[strat] += misjudgements(counts)
        self.assertLess(
            totals["contention_aligned"],
            totals["container_mean"],
            f"aligned should misjudge less: {totals}",
        )

    def test_clean_scenarios_are_diagnosed_by_both(self):
        # the two strategies must agree where there was never anything to hide
        for name in ("cpu_clean", "io_clean", "throttle_clean"):
            sc = get(name)
            for strat in ("container_mean", "contention_aligned"):
                _, verdicts, counts = run_scenario(sc, width=60.0, strategy=strat)
                self.assertEqual(misjudgements(counts), 0, f"{name}/{strat}: {counts}")

    def test_healthy_control_never_invents_a_cause(self):
        sc = get("healthy")
        for strat in ("container_mean", "contention_aligned"):
            _, verdicts, counts = run_scenario(sc, width=60.0, strategy=strat)
            self.assertEqual(counts["false_alarm"], 0, f"{strat}: {counts}")
            self.assertFalse(any(v.claims_cause for v in verdicts))

    def test_contaminated_but_flat_is_quiet_not_a_pair(self):
        # a migration + reset with no bottleneck must not manufacture a pair in
        # the *source* window where the aggregate is flat.  (The destination
        # window genuinely inflates -- absorbed accumulate history -- and is
        # allowed to keep a pair; that inflation is real, not invented.)
        sc = get("healthy_reset_migration")
        _, verdicts, counts = run_scenario(sc, width=60.0, strategy="contention_aligned")
        self.assertEqual(misjudgements(counts), 0, counts)
        source_pairs = [
            v for v in verdicts
            if v.kind == "pair" and v.window.host == "host-a"
            and v.window.start_mono < 300 <= v.window.end_mono
        ]
        self.assertFalse(source_pairs, "flat source window must stay quiet")


class VerdictShapeTests(unittest.TestCase):
    def _win(self, **kw):
        return Window("h", 0.0, 60.0, 0.0, 60.0, **kw)

    def test_single_discriminating_signature_is_a_cause(self):
        w = self._win()
        ratios = {"cpu_wait": 3.0, "device_bytes": 0.9, "device_queue": 1.0, "throttle_us": 1.0}
        v = classify(w, ratios, "contention_aligned")
        self.assertEqual(v.kind, "cause")
        self.assertEqual(v.cause, "cpu")

    def test_contaminated_single_signature_is_downgraded_to_pair(self):
        w = self._win(contaminated=True)
        ratios = {"cpu_wait": 3.0, "device_bytes": 0.9, "device_queue": 1.0, "throttle_us": 1.0}
        v = classify(w, ratios, "contention_aligned")
        self.assertEqual(v.kind, "pair")
        self.assertIn("cpu", v.alternatives)
        self.assertFalse(v.claims_cause)

    def test_gate_off_names_one_cause_anyway(self):
        # this is the naive behaviour: same evidence, no confidence gate
        w = self._win(contaminated=True)
        ratios = {"cpu_wait": 3.0, "device_bytes": 0.9, "device_queue": 1.0, "throttle_us": 1.0}
        v = classify(w, ratios, "container_mean", gate=False)
        self.assertEqual(v.kind, "cause")

    def test_quiet_window_is_none(self):
        w = self._win()
        ratios = {"cpu_wait": 1.0, "device_bytes": 1.0, "device_queue": 1.0, "throttle_us": 1.0}
        v = classify(w, ratios, "contention_aligned")
        self.assertEqual(v.kind, "none")


class SegmentTests(unittest.TestCase):
    def test_segments_separate_cause_from_pair(self):
        sc = get("cpu_migration_split")
        series, verdicts, _ = run_scenario(sc, width=60.0, strategy="contention_aligned")
        segs = segments(verdicts)
        kinds = {s.kind for s in segs}
        self.assertIn("cause", kinds)
        self.assertIn("pair", kinds)


if __name__ == "__main__":
    unittest.main()

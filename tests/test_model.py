"""Tests for the counter/clock model.  Pure stdlib, run with `python3 -m unittest`."""

import unittest

from opsan.model import Sample, Stream, audit_clock, deltas, fault_kinds_affecting_rates


def s(mono, value, wall=None, interval=15.0):
    return Sample(wall=mono if wall is None else wall, mono=mono, value=value, interval=interval)


class DeltaTests(unittest.TestCase):
    def test_plain_increment(self):
        d = deltas([s(0, 10), s(15, 25)])
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].value, 15)
        self.assertFalse(d[0].reset)
        self.assertAlmostEqual(d[0].rate, 1.0)

    def test_reset_is_flagged_not_clamped_to_zero(self):
        # 10 -> 100 -> 20 is a reset, not a negative increment
        d = deltas([s(0, 10), s(15, 100), s(30, 20)])
        self.assertFalse(d[0].reset)
        self.assertTrue(d[1].reset)
        self.assertGreater(d[1].value, 0)
        # carrying a plausible rate keeps the window from looking like a trough
        self.assertAlmostEqual(d[1].value, d[0].value, places=6)

    def test_backward_step_never_negative(self):
        d = deltas([s(0, 100), s(15, 5)])
        self.assertTrue(d[0].reset)
        self.assertGreaterEqual(d[0].value, 0)


class ClockTests(unittest.TestCase):
    def _stream(self, wall_offsets, interval=15.0):
        sams = []
        for i, off in enumerate(wall_offsets):
            mono = i * interval
            sams.append(s(mono, i, wall=mono + off, interval=interval))
        return sams

    def test_clean_clock(self):
        rep = audit_clock(self._stream([0, 0, 0, 0]))
        self.assertTrue(rep.clean)
        self.assertEqual(rep.fixes, [])

    def test_jump_is_isolated_step(self):
        # one interval where wall gains 25 s
        rep = audit_clock(self._stream([0, 0, 25, 25, 25]))
        kinds = [f.kind for f in rep.fixes]
        self.assertEqual(kinds, ["jump"])

    def test_progressive_slow_clock_is_drift_not_many_jumps(self):
        # wall falls behind by 2s each interval from index 3 on
        offs = [0, 0, 0, -2, -4, -6, -8]
        rep = audit_clock(self._stream(offs))
        kinds = [f.kind for f in rep.fixes]
        self.assertEqual(kinds, ["drift"])
        self.assertNotIn("stall", kinds)

    def test_jump_and_drift_do_not_poison_rates(self):
        rep_jump = audit_clock(self._stream([0, 0, 25, 25]))
        rep_drift = audit_clock(self._stream([0, 0, -2, -4, -6]))
        self.assertEqual(fault_kinds_affecting_rates(rep_jump.fixes), [])
        self.assertEqual(fault_kinds_affecting_rates(rep_drift.fixes), [])

    def test_stall_poisons_denominator(self):
        # monotonic gap of 120 s against a 15 s interval
        sams = [s(0, 0), s(15, 1), s(135, 2), s(150, 3)]
        rep = audit_clock(sams)
        kinds = [f.kind for f in rep.fixes]
        self.assertIn("stall", kinds)
        self.assertTrue(fault_kinds_affecting_rates(rep.fixes))


class StreamTests(unittest.TestCase):
    def test_value_at_zero_order_hold(self):
        st = Stream("x", [s(0, 5), s(30, 9)])
        self.assertEqual(st.value_at(10), 5)
        self.assertEqual(st.value_at(30), 9)
        self.assertEqual(st.value_at(-1), 0)


if __name__ == "__main__":
    unittest.main()

import io
import unittest
from contextlib import redirect_stdout

from check_jmh import METHODS, PREFIX, UNITS, compare


class GateTest(unittest.TestCase):
    def setUp(self):
        self.baseline = {
            name: {mode: {"median": 100, "margin_pct": 20} for mode in UNITS}
            for name in METHODS
        }
        self.rows = [
            dict(benchmark=PREFIX + name, mode=mode,
                 primaryMetric=dict(score=100, scoreUnit=unit, scorePercentiles={"99.0": 100}))
            for name in METHODS for mode, unit in UNITS.items()
        ]

    def failed(self):
        with redirect_stdout(io.StringIO()):
            return compare(self.rows, self.baseline)

    def test_throughput_floor(self):
        metric = self.rows[0]["primaryMetric"]
        for value in [150, 80, 79]:
            metric["score"] = value
            self.assertEqual(self.failed(), value < 80)

    def test_tail_regression_with_unchanged_mean(self):
        for value in [50, 120, 121]:
            self.rows[1]["primaryMetric"]["scorePercentiles"]["99.0"] = value
            self.assertEqual(self.failed(), value > 120)

    def test_missing_or_duplicate(self):
        for rows in [[], self.rows[1:], self.rows + self.rows[:1]]:
            self.rows = rows
            with self.assertRaises(ValueError):
                self.failed()

    def test_missing_p99(self):
        del self.rows[1]["primaryMetric"]["scorePercentiles"]["99.0"]
        with self.assertRaises(KeyError):
            self.failed()

    def test_incomplete_baseline(self):
        del self.baseline["decode_list"]
        with self.assertRaises(ValueError):
            self.failed()

    def test_wrong_units(self):
        self.rows[0]["primaryMetric"]["scoreUnit"] = "ops/s"
        with self.assertRaises(ValueError):
            self.failed()

    def test_invalid_scores(self):
        for value in [0, -1, True, "NaN", float("nan"), float("inf")]:
            self.rows[0]["primaryMetric"]["score"] = value
            with self.assertRaises(ValueError):
                self.failed()


if __name__ == "__main__":
    unittest.main()

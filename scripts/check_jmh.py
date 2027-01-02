"""Compare one complete heavy JMH run with the hosted Linux baseline."""
import json
import math
import sys
from pathlib import Path

PREFIX = "io.toonformat.toon4s.jmh.EncodeDecodeBench."
METHODS = ("decode_list", "decode_nested", "decode_tabular", "encode_object")
UNITS = {"thrpt": "ops/ms", "sample": "ms/op"}


def positive(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"expected a finite positive number, got {value!r}")
    return value


def compare(results, baseline):
    expected = {(name, mode) for name in METHODS for mode in UNITS}
    if set(baseline) != set(METHODS):
        raise ValueError("baseline must cover exactly the heavy benchmarks")
    scores = {}
    for row in results:
        name = row["benchmark"].removeprefix(PREFIX)
        mode = row["mode"]
        if row["benchmark"] != PREFIX + name or (name, mode) not in expected:
            raise ValueError(f"unexpected or duplicate result: {name} {mode}")
        expected.remove((name, mode))
        metric = row["primaryMetric"]
        if metric["scoreUnit"] != UNITS[mode]:
            raise ValueError(f"wrong units for {name} {mode}")
        score = positive(metric["score"])
        if mode == "sample":
            score = positive(metric["scorePercentiles"]["99.0"])
        scores[name, mode] = score
    if expected:
        raise ValueError(f"missing results: {sorted(expected)}")

    failed = False
    print("| Benchmark | Metric | Observed | Expected | Margin | Limit | Result |")
    print("|---|---|---:|---:|---:|---:|---|")
    for name in METHODS:
        for mode, unit in UNITS.items():
            ref = baseline[name][mode]
            center = positive(ref["median"])
            margin = positive(ref["margin_pct"])
            value = scores[name, mode]
            if mode == "thrpt":
                limit = positive(center * (1 - margin / 100))
                bad = value < limit
                label = f"min {limit:.6g}"
            else:
                limit = center * (1 + margin / 100)
                bad = value > limit
                label = f"max {limit:.6g}"
                unit = "p99 " + unit
            failed |= bad
            print(f"| {name} | {unit} | {value:.6g} | {center:.6g} | {margin}% | "
                  f"{label} | {'FAIL' if bad else 'pass'} |")
    return failed


if __name__ == "__main__":
    try:
        data = json.loads(Path(sys.argv[1]).read_text())
        baseline = json.loads(Path(__file__).with_name("jmh-baseline.json").read_text())
        sys.exit(int(compare(data, baseline)))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
        sys.exit(f"Invalid JMH input: {exc}")

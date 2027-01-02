# Heavy JMH regression checks

Run `bash scripts/jmh-heavy.sh` and then `python3 scripts/check_jmh.py /tmp/jmh.json`.
The check uses throughput (ops/ms, higher is better) and the 99th percentile
of sampled operation times (ms/op, lower is better). It rejects incomplete
results. A score on the limit passes. A faster score always passes.

## Calibration

[Six GitHub Actions jobs](https://github.com/Harshit-2118/toon4s/actions/runs/53291554766)
ran identical benchmark code from `79926a9e884633ea8650b37a74cae24275714e3f`
with the two-mode script on `ubuntu-latest`, Temurin 21, one fork and one thread.
Each mode used five 2-second warmups and five 2-second measurement iterations.
A [seventh unchanged run](https://github.com/Harshit-2118/toon4s/actions/runs/53292155140)
fell below all four original throughput floors. We included its reported
scores (six significant digits, CPU model unavailable) and recomputed all
limits with the same rule before testing fresh controls. The slowdown
experiment is excluded from calibration.

Each row below is a separate VM. The two tables use the same job IDs.
Scores are rounded for display.

### Throughput (ops/ms)

| Job | CPU | decode_list | decode_nested | decode_tabular | encode_object |
|---|---|---:|---:|---:|---:|
| 165036925195 | 9V74 | 597.31677 | 441.62292 | 647.01476 | 611.6014 |
| 165036925391 | 9V45 | 738.45306 | 602.94314 | 863.23765 | 789.7149 |
| 165036925397 | 9V45 | 771.76631 | 603.15466 | 879.92566 | 812.73946 |
| 165036925463 | 6975P-C | 741.56197 | 576.05976 | 836.2124 | 791.71123 |
| 165036925465 | 6973P-C | 719.11191 | 550.67825 | 779.37824 | 721.634 |
| 165036925485 | 9V45 | 823.4605 | 643.01616 | 909.21812 | 844.25972 |
| 165038841604 | unknown | 450.691 | 347.866 | 500.192 | 456.646 |

### Sample p99 (ms/op)

| Job | CPU | decode_list | decode_nested | decode_tabular | encode_object |
|---|---|---:|---:|---:|---:|
| 165036925195 | 9V74 | 0.002792 | 0.003804 | 0.00298316 | 0.002784 |
| 165036925391 | 9V45 | 0.00204552 | 0.002484 | 0.001742 | 0.002132 |
| 165036925397 | 9V45 | 0.001992 | 0.002392 | 0.001682 | 0.001912 |
| 165036925463 | 6975P-C | 0.003088 | 0.00318 | 0.002748 | 0.003016 |
| 165036925465 | 6973P-C | 0.00378 | 0.003412 | 0.003319 | 0.00335336 |
| 165036925485 | 9V45 | 0.002964 | 0.002612 | 0.001622 | 0.0018529 |
| 165038841604 | unknown | 0.003948 | 0.00548 | 0.003604 | 0.003744 |

## Setting limits

The [baseline](../scripts/jmh-baseline.json) uses the median of the seven
job scores per metric. For each row, take the larger of three sample
standard deviations and the largest observed slowdown from the median.
Divide by the median, multiply by 100 and round up to a whole percent.
Subtract that percentage from the median for throughput and add it for p99.
Variance uses the sample denominator (n − 1) and squared metric units.
CV is the sample standard deviation divided by the mean.

| Benchmark | Metric | Variance | CV | Margin |
|---|---|---:|---:|---:|
| decode_list | throughput | 16031.4 | 18.3% | 52% |
| decode_nested | throughput | 11090 | 19.6% | 55% |
| decode_tabular | throughput | 22077 | 19.2% | 54% |
| encode_object | throughput | 19188.7 | 19.3% | 53% |
| decode_list | p99 | 5.77454e-07 | 25.8% | 77% |
| decode_nested | p99 | 1.16451e-06 | 32.3% | 102% |
| decode_tabular | p99 | 6.98896e-07 | 33.1% | 92% |
| encode_object | p99 | 5.47213e-07 | 27.6% | 80% |

These are broad limits for large regressions. Seven jobs across mixed CPUs
give a first estimate of hosted variability, with no guaranteed false alarm
rate. Individual CPU differences and code changes cannot be separated in a
single hosted comparison. In particular, nested p99 can double and still
pass. Local runs, different JVMs and different workloads need independent
baselines.

On a failure, inspect the job summary and the uploaded JMH JSON. Repeat
the base and candidate on matching runners before attributing a change
to code. When changing the harness or runner, repeat the calibration on
an unchanged reference revision and review the scores and margins together.

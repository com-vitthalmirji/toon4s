# Performance and guard evidence

Only a **measured** row can support a performance figure in the README, within the stated limit.
A source for a deferred figure records where it appeared. It does not establish the result.
The [publication snapshot](https://github.com/com-vitthalmirji/toon4s/tree/79926a9e884633ea8650b37a74cae24275714e3f)
pins the original documents, including their figures and charts. For historical figures, read the source path at that revision. Current documentation may omit the figure.

- **implemented** means code exists. No execution is claimed.
- **compiled** means a build log confirms compilation and linting only.
- **executed** requires a run log showing that the correctness assertion passed.
- **verified** requires a passing control and a failing run after deliberate breakage.
- **measured** requires raw results, input and timing boundaries, warmup policy, revision and hardware.
- **deferred** records a missing check or control. **open** means no evidence and no claim.

Claim | Status | Source | Limit
--- | --- | --- | ---
Heavy JMH list 784.240 ± 3.439 ops/ms | deferred | README.md | 2025-12-10 summary only, no raw run
Heavy JMH nested 570.729 ± 0.844 ops/ms | deferred | README.md | Same run, no input revision
Heavy JMH tabular 874.285 ± 3.410 ops/ms | deferred | README.md | Five warmups and five measurements of 2 s on M-series Java 21.0.9, exact CPU unknown
Heavy JMH object 600.403 ± 1.240 ops/ms | deferred | README.md | Same run, no paired baseline
Earlier encode 520 and tabular/list/nested 838/745/538 ops/ms | deferred | README.md | No matched JToon runs
2025-12-09 graphic 838 tabular and 520 encode ops/ms | deferred | docs/images/toon4s-usp.svg | No archived JMH output
Comparison chart 200/200/138.9 encode and 415/389/275 decode ops/ms | deferred | docs/images/toon4s-compare.svg | No matching harness across runtimes
Alternate chart tabular/list/nested 866/863/625 and encode 214 ops/ms | deferred | docs/images/toon4s-usp2.svg | No run metadata beyond Java version
Encode 287 to 600 and tabular 417 to 874 ops/ms, roughly 2x | deferred | docs/ARCHITECTURE.md | Also in spec and changelog, no matched before and after logs
P0 20–30%, P1 45–70%, P2 4–15% gains | deferred | docs/ARCHITECTURE.md | No isolated stage measurements
660 ops/ms average | deferred | docs/ARCHITECTURE.md | Workload mix unknown
20% immutability penalty | deferred | README.md | No equivalent mutable control
30–60% token savings and 40–60% for tags | deferred | README.md | No paired tokenizer output, no cost guarantee
Retrieval accuracy 70% JSON and 65% TOON | deferred | README.md | Tasks and prompts unspecified
Spark users/order/invoice/company accuracy 90.5/78.6/52.4/0% and savings 22/18/12/n.a.% | deferred | spark-integration/README.md | External generation study, 85–95% guidance is an estimate
Spark example 40%, depth estimates 20–25/15–20/10–15/0–5% | deferred | spark-integration/examples/README.md | No per-shape tokenizer records
Spark aggregate 881 rows, 89203 vs 195928 bytes and 22378 vs 48982 tokens (−119.64%, −118.88%) | deferred | spark-integration/docs/case-studies.md | Single local observation on private CSV, no saved inputs
Spark JSON 1493 ms vs TOON 795 ms | deferred | spark-integration/docs/case-studies.md | Spark 4.1.1 local, no warmup or hardware record
JMH reporting | implemented | scripts/jmh-heavy.sh | Soft timeout and scores do not demonstrate a regression check
Budget threshold 20% | implemented | .github/workflows/ci.yml | No deliberate below-budget failure recorded
Pending conformance outcomes | implemented | core/src/test/scala/io/toonformat/toon4s/ConformanceSuite.scala | Guard exists, no mutation log linked
Number normalization equivalence | implemented | core/src/test/scala/io/toonformat/toon4s/encode/NumberNormalizeEquivalenceSpec.scala | No deliberate breakage log linked
Row check 625 of 650 cuts on 50 rows | executed | docs/row-check-run.md | Only this generated table, no mutation check
Shared-runner slowdown threshold | open | - | Runner variability unquantified

Run `python3 scripts/claims.py > claims.json` from the repository root. CI validates the table
and generates the same JSON. For a promotion, replace the source path with a checked-in evidence
file linking the job or revision and stating the result. Reviewers check its contents.
The README rule is enforced in review. A green ledger check only establishes structure and file presence. See [#262](https://github.com/com-vitthalmirji/toon4s/issues/262)
for the separate benchmark gate.

# Row count fixture check

[Source revision](https://github.com/com-vitthalmirji/toon4s/blob/79926a9e884633ea8650b37a74cae24275714e3f/core/src/test/scala/io/toonformat/toon4s/RowCheckSpec.scala#L126-L139)
on OpenJDK 21.0.13.1, Scala 2.13.18 and MUnit 1.2.1. Compiled core and the suite with scalac,
then ran `org.junit.runner.JUnitCore io.toonformat.toon4s.RowCheckSpec` locally.

```
JUnit version 4.13.2
.............
Time: 0.591

OK (13 tests)

```

The suite checks 650 possible cuts and asserts the exact 25 missed positions.
This establishes the result for one generated table only. No mutation test was run on this guard.

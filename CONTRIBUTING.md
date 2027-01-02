# Contributing

Thanks for your interest in contributing to toon4s.

## Your first contribution

You need JDK 21 and sbt. From a fresh clone:

```bash
git clone https://github.com/com-vitthalmirji/toon4s.git
cd toon4s
sbt test                            # core and cli on the default Scala (3.3), and spark-integration on 2.13
```

While you work, run only the suite you are changing, then format:

```bash
sbt "core/testOnly *DecodeSpec"     # one suite; the pattern matches the class name
sbt "cli/testOnly *InferModeSpec"
sbt scalafmtAll                     # format main and test sources; CI fails on unformatted code
```

Before you request review, run the local Linux CI preflight (JDK 21, sbt,
scala-cli, Git, Python 3, jq and the standard Linux util-linux/coreutils tools):

```bash
./scripts/ci-preflight.sh
```

Allow tens of minutes with warm caches, and potentially an hour or longer
on a cold cache. Each step prints its label and output, stopping at the
first gating failure. The script serializes concurrent preflight runs for
the same user, even across checkouts; avoid running other sbt commands in
parallel. No sudo or GitHub credentials are required, but dependency and
spec downloads need internet access.

It covers the locally reproducible Linux checks, including both Scala
and Spark versions, core Scaladoc, the published-artifact quickstart,
token savings, and the JMH run. It does not execute macOS advisory checks,
the Windows gating shard, or GitHub-only setup/artifacts/comments. Spark
Scaladoc failures are warnings, as in CI. A green local run does not
guarantee a green pull request on GitHub.

Run `./scripts/ci-preflight.sh --check-workflow` to check the workflow
snapshot without building. If it reports drift, review the workflow's
jobs, commands, matrix, conditions and advisory steps, update the
preflight mapping, then update its SHA-256 digest using
`sha256sum .github/workflows/ci.yml`. This deliberately fails closed on
any change, including comment-only edits. Do not just refresh the digest.
The preflight's offline orchestration tests can be run with
`python3 -m unittest discover -s scripts/tests -v`.

### Conformance fixtures

`core/src/test/resources` holds JSON fixtures copied verbatim from the
[TOON spec](https://github.com/toon-format/spec), in one directory per spec version:

| Directory         | Suite                    | Spec                                        |
|-------------------|--------------------------|---------------------------------------------|
| `conformance`     | `ConformanceSuite`       | 3.3, the version toon4s implements          |
| `conformance-4.4` | `Toon44ConformanceSuite` | 4.4, with the open cases in a separate list |

`sbt "core/testOnly *.ConformanceSuite"` runs only the 3.3 suite, and `*.Toon44ConformanceSuite` only the 4.4 one.

`conformance-4.4-pending.txt` lists the 4.4 cases that toon4s doesn't support yet, each with the way it fails:
`wrong value`, `no error` (an invalid document is accepted), the type of the error, like `syntax error`, or `exception`.
When a change makes a case pass, or fail in another way, the suite fails until you update its line.

Do not edit a fixture by hand: if behaviour should change, the change belongs in the spec first. To move to a newer spec
revision, copy its `tests/fixtures/{encode,decode}` directories over ours, update the commit of that suite in
`scripts/check-spec-fixtures-sync.sh`, and run the script, which clones the spec and fails on any difference:

```bash
./scripts/check-spec-fixtures-sync.sh
```

## Before you open a pull request

- Open an issue first for large changes.
- Keep pull requests focused and small.
- Add or update tests for behavior changes.
- Update docs when user behavior changes.

## Local checks

- Run project checks before pushing.
- For Spark integration work, run `sparkIntegration/compile` and relevant tests.

## Style and review

- Follow existing code style and project docs.
- Use clear commit messages.
- Be respectful and practical in review discussions.

## Dependency updates

Dependencies, sbt plugins and Scala versions are updated by [Scala Steward](https://github.com/scala-steward-org/scala-steward),
configured in `.scala-steward.conf`. Its pull requests run the same CI as any other. Two lines are pinned:

- Scala 3 stays on the 3.3.x LTS line, so downstream users are not forced onto a newer Scala 3.
- Spark in the default build stays on 3.5.x; the `spark-compat` CI job covers the other supported Spark lines.

To move either line, change the pin in `.scala-steward.conf` in the same pull request that updates the version.

## Issues and support

- Use GitHub Issues for bugs, regressions, and feature requests.
- Include Spark version, Scala version, and a minimal repro.
- Maintainers triage new issues and follow up through issue threads.
- Look for `good first issue` and `help wanted` labels if you want a small starter task.

## Helpful guide

- https://opensource.guide/
- See `MAINTAINERS.md` for maintainer coverage and continuity notes.

---

## Development & quality gates

```bash
sbt scalafmtCheckAll   # formatting
sbt +test              # Scala 2.13 and 3.3 suites
./smoke-tests/run-smoke.sh
```

Releases are fully automated, but a maintainer must first complete the release prerequisites
(namespace approval and PGP key upload) before the GitHub Actions workflows can publish to
Maven Central.

GitHub actions runs:

1. **Quick checks**: scalafmt + `+compile` on Ubuntu.
2. **Matrix tests**: Linux Scala 2.13 & 3.3, Windows Scala 3.3 (gating), and macOS Scala 3.3 (advisory), with test-report artifacts when a shard fails.
3. **Spark compatibility**: `sparkIntegration/test` on Spark 3.5.0 and 4.0.1 (runs in parallel).
4. **Smoke**: CLI round trip script on Ubuntu.
5. **All checks pass** “gate” job.

### Performance (JMH)

- Quick run (single iteration, small windows):

```
sbt "jmh/jmh:run -i 1 -wi 1 -r 500ms -w 500ms -f1 -t1 io.toonformat.toon4s.jmh.EncodeDecodeBench.*"
```

- Typical run:

```
sbt "jmh/jmh:run -i 5 -wi 5 -f1 -t1 io.toonformat.toon4s.jmh.EncodeDecodeBench.*"
```

Or use aliases:

```
sbt jmhDev   # quick check
sbt jmhFull  # heavy run
```

#### Benchmarks methodology

- Intent: publish indicative throughput numbers for common shapes (tabular, lists, nested objects) under reproducible
  settings.
- Harness: JMH via `sbt-jmh` 0.4.5. Single thread (`-t1`), single fork (`-f1`).
- Quick config: `-i 1 -wi 1 -r 500ms -w 500ms` (fast sanity; noisy but useful for local checks).
- Heavy config: `-i 5 -wi 5 -r 2s -w 2s` (more stable). CI runs this set with a soft 150s guard.
- Reporting: CI also emits JSON (`-rf json -rff /tmp/jmh.json`) and posts a summary table on PRs.
- Machine baseline (indicative): macOS Apple M‑series (M2/M3), Temurin Java 21, default power settings.
- Guidance: close heavy apps/IDEs, plug in AC power, warm JVM before measurement. Numbers vary by OS/JVM/data
  shapes-treat them as relative, not absolute.

### Zero-overhead visitor pattern (v0.2.0+)

For Apache Spark-style workloads processing millions of rows, toon4s provides a **composable visitor pattern** that
eliminates intermediate allocations:

```scala
import io.toonformat.toon4s.visitor._

// Compose: Repair LLM output → Filter sensitive keys → Encode
val visitor = new JsonRepairVisitor(
  new FilterKeysVisitor(
    Set("password", "ssn", "api_key"),
    new StringifyVisitor(indent = 2)
  )
)

// Single pass, zero intermediate trees
val cleanToon: String = Dispatch(llmJson, visitor)
```

**Visitor composition flow:**

```mermaid
flowchart LR
    JSON["JsonValue Tree"] --> DISPATCH["Dispatch"]
    DISPATCH --> REPAIR["JsonRepairVisitor"]
    REPAIR --> FILTER["FilterKeysVisitor"]
    FILTER --> STRINGIFY["StringifyVisitor"]
    STRINGIFY --> OUTPUT["TOON String"]
    style JSON fill:#e1f5ff,stroke:#0066cc,color:#000
    style DISPATCH fill:#fff4e1,stroke:#cc8800,color:#000
    style REPAIR fill:#f0e1ff,stroke:#8800cc,color:#000
    style FILTER fill:#f0e1ff,stroke:#8800cc,color:#000
    style STRINGIFY fill:#f0e1ff,stroke:#8800cc,color:#000
    style OUTPUT fill:#e1ffe1,stroke:#2d7a2d,color:#000
```

**Performance comparison:**

```mermaid
flowchart TD
    subgraph WITHOUT["Without visitors - O(n) space"]
        W1["parse(row)"] --> W2["Tree 1"]
        W2 --> W3["filter(tree1)"]
        W3 --> W4["Tree 2"]
        W4 --> W5["encode(tree2)"]
        W5 --> W6["String"]
    end

    subgraph WITH["With visitors - O(d) space"]
        V1["Dispatch(row, visitor)"] --> V2["Single Pass"]
        V2 --> V3["String"]
    end

    style W2 fill:#ffe1e1,stroke:#cc0000,color:#000
    style W4 fill:#ffe1e1,stroke:#cc0000,color:#000
    style W6 fill:#e1ffe1,stroke:#2d7a2d,color:#000
    style V1 fill:#f0e1ff,stroke:#8800cc,color:#000
    style V2 fill:#fff4e1,stroke:#cc8800,color:#000
    style V3 fill:#e1ffe1,stroke:#2d7a2d,color:#000
```

**Dispatch algorithm (how visitor traversal works):**

```mermaid
flowchart TD
    START["Dispatch(json, visitor)"] --> MATCH{Pattern match JsonValue}
    MATCH -->|" JString(s) "| VS["visitor.visitString(s)"]
    MATCH -->|" JNumber(n) "| VN["visitor.visitNumber(n)"]
    MATCH -->|" JBool(b) "| VB["visitor.visitBool(b)"]
    MATCH -->|" JNull "| VNULL["visitor.visitNull()"]
    MATCH -->|" JArray(elems) "| ARR["Map over elements:\nDispatch(elem, visitor)"]
    MATCH -->|" JObj(fields) "| OBJ["visitor.visitObject()"]
    ARR --> VARR["visitor.visitArray(results)"]
    OBJ --> LOOP{"For each (key, value)"}
    LOOP --> VKEY["objVisitor.visitKey(key)"]
    VKEY --> VVAL["objVisitor.visitValue()"]
    VVAL --> REC["Dispatch(value, newVisitor)"]
    REC --> VVALRES["objVisitor.visitValue(result)"]
    VVALRES --> LOOP
    LOOP -->|" Done "| DONE["objVisitor.done()"]
    VS --> RETURN["Return T"]
    VN --> RETURN
    VB --> RETURN
    VNULL --> RETURN
    VARR --> RETURN
    DONE --> RETURN
    style START fill:#e1f5ff,stroke:#0066cc,color:#000
    style MATCH fill:#fff4e1,stroke:#cc8800,color:#000
    style VS fill:#f0e1ff,stroke:#8800cc,color:#000
    style VN fill:#f0e1ff,stroke:#8800cc,color:#000
    style VB fill:#f0e1ff,stroke:#8800cc,color:#000
    style VNULL fill:#f0e1ff,stroke:#8800cc,color:#000
    style ARR fill:#f0e1ff,stroke:#8800cc,color:#000
    style OBJ fill:#f0e1ff,stroke:#8800cc,color:#000
    style VARR fill:#f0e1ff,stroke:#8800cc,color:#000
    style LOOP fill:#fff4e1,stroke:#cc8800,color:#000
    style VKEY fill:#f0e1ff,stroke:#8800cc,color:#000
    style VVAL fill:#f0e1ff,stroke:#8800cc,color:#000
    style REC fill:#fff4e1,stroke:#cc8800,color:#000
    style VVALRES fill:#f0e1ff,stroke:#8800cc,color:#000
    style DONE fill:#f0e1ff,stroke:#8800cc,color:#000
    style RETURN fill:#e1ffe1,stroke:#2d7a2d,color:#000
```

**ObjectVisitor lifecycle (zero-overhead secret):**

```mermaid
sequenceDiagram
    participant D as Dispatch
    participant V as Visitor[T]
    participant OV as ObjectVisitor[T]
    participant DS as Downstream Visitor
    Note over D, DS: Processing JObj({"name": "Ada", "age": 30})
    D ->> V: visitObject()
    V ->> OV: Create ObjectVisitor
    OV -->> D: Return objVisitor

    loop For each field
        D ->> OV: visitKey("name")
        Note over OV: Store key, no allocation yet
        D ->> OV: visitValue()
        OV ->> DS: Return new visitor for value
        D ->> DS: Dispatch(JString("Ada"), visitor)
        DS -->> D: Return result: T
        D ->> OV: visitValue(result)
        Note over OV: Forward (key, T) to downstream
    end

    D ->> OV: done()
    OV -->> D: Return final T
    Note over D, DS: Zero intermediate trees - results flow directly!
```

**Key visitors:**

- `StringifyVisitor` - Terminal visitor producing TOON strings
- `ConstructionVisitor` - Terminal visitor reconstructing JsonValue trees
- `FilterKeysVisitor` - Intermediate visitor removing sensitive fields
- `JsonRepairVisitor` - Fixes malformed LLM JSON (converts string "true" → JBool, normalizes keys, etc.)
- `StreamingEncoder` - Streams directly to Writer for large datasets
- `TreeWalker[T]` - Universal adapter for encoding from Jackson JsonNode, Circe Json, Play JSON, etc. without JsonValue
  conversion
- `TreeConstructionVisitor[T]` - Universal adapter for decoding to Jackson JsonNode, Circe Json, etc. without JsonValue
  intermediate
- `VisitorConverter[T]` - Typeclass for converting domain models to JsonValue with `.toJsonValue` syntax

**Performance:** O(n) time, O(d) space where d = depth. Perfect for processing millions of rows with constant memory.

**Jackson/Circe interop (zero-overhead, typeclass pattern):**

```scala
import io.toonformat.toon4s.visitor.TreeWalkerOps._

// Setup: copy JacksonWalker adapter from TreeWalker scaladocs
implicit val walker: TreeWalker[JsonNode] = JacksonWalker

// Encode: Jackson JsonNode → TOON (zero JsonValue intermediate)
val jacksonNode: JsonNode = objectMapper.readTree(apiResponse)
val toon: String = jacksonNode.toToon(indent = 2)
val filtered: String = jacksonNode.toToonFiltered(Set("password"), indent = 2)

// Decode: TOON → Jackson JsonNode (zero JsonValue intermediate)
val factory = JsonNodeFactory.instance
val jacksonNode: JsonNode = Toon.decode(toonString)
  .map(Dispatch(_, JacksonConstructionVisitor(factory)))
  .fold(throw _, identity)
```

See `TreeWalker` and `TreeConstructionVisitor` scaladocs for complete Jackson/Circe adapter examples (copy-paste ready).

See also: `io.toonformat.toon4s.visitor` package docs
and [Li Haoyi's article](https://www.lihaoyi.com/post/ZeroOverheadTreeProcessingwiththeVisitorPattern.html).

### Streaming visitors

- Tabular rows only:

```scala
import io.toonformat.toon4s.decode.Streaming

val reader = new java.io.StringReader(
  """
users[2]{id,name}:
  1,Ada
  2,Bob
""".stripMargin)
Streaming.foreachTabular(reader) { (key, fields, values) =>
  // key = Some("users"), fields = List("id","name"), values = Vector("1","Ada") then Vector("2","Bob")
}
```

- Nested arrays with path:

```scala
val reader2 = new java.io.StringReader(
  """
orders[1]{id,items}:
  1001,[2]{sku,qty}:
    A1,2
    B2,1
""".stripMargin)
Streaming.foreachArrays(reader2)({ (path, header) =>
  // path: Vector("orders") when header key is bound
})({ (path, header, values) =>
  // values: Vector("A1","2"), then Vector("B2","1")
})
```

When to use streaming

- Validate/model‑check tabular sections quickly (row counts, required columns) without allocating a full AST.
- Pipe rows directly to sinks (CSV writers, database ingesters, online aggregation) for large payloads.
- Pre‑filter/transform rows on the fly before passing trimmed data to LLMs.
- Keep full `Toon.decode` for non‑tabular or when you need the entire tree (e.g., complex nested edits).

---


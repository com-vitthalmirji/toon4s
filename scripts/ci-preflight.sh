#!/usr/bin/env bash
# Local Linux preflight for .github/workflows/ci.yml.
# Plan for tens of minutes with a warm cache; a cold cache may take an hour or
# longer (estimates, not a measured SLA). Steps announce themselves before running.
# Core scaladoc resolves links more strictly than compilation.
# CLI and Spark tests fork their own JVMs; failures are labelled accordingly.
# macOS is advisory and is not part of this preflight. Windows is gating in CI
# but is not reproduced on Linux. A local pass does NOT guarantee a green PR.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# Strict snapshot: review *all* changes (jobs, matrix, commands, conditions,
# continue-on-error, setup) before updating this digest and the mapping below.
# Even comment-only changes require an explicit review. This deliberately fails
# closed rather than silently accepting an unknown or changed gate.
WORKFLOW_SHA256=35107667dd3ee3342a39e3b02b9421213abdcf4f53a34edbe2ace63ddee68833
check_workflow() {
  local actual
  if ! actual=$(sha256sum .github/workflows/ci.yml); then
    echo "RED [workflow drift]: Cannot read .github/workflows/ci.yml" >&2
    return 1
  fi
  if [[ ${actual%% *} != "$WORKFLOW_SHA256" ]]; then
    echo "RED [workflow drift]: CI changed; review and update the local gate mapping and digest." >&2
    return 1
  fi
}

case "${1-}" in
  --help|-h)
    if [[ $# != 1 ]]; then echo 'Unexpected arguments' >&2; exit 2; fi
    echo 'Usage: scripts/ci-preflight.sh [--check-workflow]'
    echo 'Run the locally reproducible Linux CI gates; no Windows/macOS or GitHub service parity.'
    echo '--check-workflow checks the tracked workflow snapshot only, without running builds.'
    exit 0
    ;;
  --check-workflow)
    if [[ $# != 1 ]]; then echo 'Unexpected arguments' >&2; exit 2; fi
    check_workflow
    echo 'Workflow snapshot matches (no build or test was run).'
    exit 0
    ;;
  '') if [[ $# != 0 ]]; then echo 'Unexpected arguments' >&2; exit 2; fi ;;
  *) echo 'Unknown argument; use --help' >&2; exit 2 ;;
esac

if [[ $(uname -s) != Linux ]]; then
  echo 'RED [prerequisites]: This preflight supports Linux only.' >&2
  exit 1
fi
for tool in sha256sum flock git sbt scala-cli python3 jq; do
  if ! command -v "$tool" >/dev/null; then
    echo "RED [prerequisites]: Missing $tool" >&2
    exit 1
  fi
done
check_workflow
JAVA=java
if [[ -n ${JAVA_HOME:-} ]]; then JAVA="$JAVA_HOME/bin/java"; fi
if ! java_version=$("$JAVA" -version 2>&1) || [[ ! $java_version =~ version\ [\"]21([.\"]|-) ]]; then
  echo "RED [prerequisites]: JDK 21 is required (check JAVA_HOME and PATH)." >&2
  exit 1
fi

# All preflight runs by the same user share a lock even across checkouts.
# Do not unlink a locked file: a waiting process may still hold its inode.
# Ordinary sbt invocations do not participate in this lock; avoid them during
# preflight. Different user accounts have separate caches/locks.
umask 077
lock_dir="$HOME/.cache/toon4s"
mkdir -p "$lock_dir"
exec 9>>"$lock_dir/ci-preflight.lock"
if ! flock -n 9; then
  echo 'Waiting for another toon4s preflight to finish...'
  flock 9
fi
# A checkout could have changed while this process waited.
check_workflow
tmp_dir=$(mktemp -d /tmp/toon4s-preflight.XXXXXXXX)
trap 'rm -rf -- "$tmp_dir"' EXIT
trap 'echo "RED [interrupted]: Preflight cancelled." >&2; exit 130' INT
trap 'echo "RED [interrupted]: Preflight terminated." >&2; exit 143' TERM

run_step() {
  local label=$1
  shift
  echo
  printf 'RUN [%s] (waiting for completion; cold builds can take minutes)\n' "$label"
  if "$@"; then
    printf 'GREEN [%s]\n' "$label"
  else
    local rc=$?
    printf 'RED [%s] (exit %s)\n' "$label" "$rc" >&2
    exit "$rc"
  fi
}

# Source order of CI jobs and their steps (Linux matrix entries only).
# Clean each independent CI shard to avoid reusing previous Scala/Spark output.
run_step 'fixture-sync / spec fixture sync' env -u SPEC_REPO_URL ./scripts/check-spec-fixtures-sync.sh
run_step 'quick-checks / clean workspace' sbt clean
run_step 'quick-checks / scalafmt' sbt clean scalafmtCheckAll
run_step 'quick-checks / scalafix' sbt clean 'sparkIntegration/scalafixAll --check'
run_step 'quick-checks / cross compile' sbt clean +compile
run_step 'quick-checks / MiMa' sbt clean core/mimaReportBinaryIssues sparkIntegration/mimaReportBinaryIssues

for scala in 3.3.8 2.13.18; do
  run_step "test / Scala $scala / clean" sbt clean
  # CLI ExitCodeSpec starts another JVM; Spark tests also use Test / fork.
  run_step "test / Scala $scala / includes forked JVM suites" sbt -Dsbt.log.noformat=true "++$scala" test
done
echo 'SKIP [test / Windows]: CI-only gating matrix entry.'
echo 'SKIP [test-macos]: Advisory CI job.'

for spark in 3.5.0 4.0.1; do
  run_step "spark-compat / Spark $spark / clean" sbt clean
  run_step "spark-compat / Spark $spark / forked JVM tests" sbt -Dsbt.log.noformat=true "-Dtoon4s.spark.version=$spark" sparkIntegration/test
done
run_step 'scaladoc / core (strict links)' sbt clean -Dsbt.log.noformat=true core/doc
echo 'RUN [scaladoc / spark-integration (CI non-gating step)]'
if sbt -Dsbt.log.noformat=true sparkIntegration/doc; then
  echo 'GREEN [scaladoc / spark-integration]'
else
  echo 'WARNING [scaladoc / spark-integration]: CI uses continue-on-error.' >&2
fi

run_step 'smoke / clean' sbt clean
run_step 'smoke / CLI round trip' ./smoke-tests/run-smoke.sh
run_step 'smoke / published-artifact scala-cli quickstart' scala-cli run examples/scala-cli/quickstart.scala --server=false

run_step 'budget / clean' sbt clean
run_step 'budget / build CLI' sbt -Dsbt.log.noformat=true cli/stage
# Same dataset, tokenizer and 20% workflow default; private temp files rather
# than CI's fixed /tmp paths. The following shell propagates pipeline failures.
run_step 'budget / token savings (minimum 20%)' bash -euo pipefail -c '
  dir=$1
  cat > "$dir/budget.json" <<JSON
{
  "users": [
    {"id":1, "name":"Ada", "email":"ada@example.com", "age":30},
    {"id":2, "name":"Bob", "email":"bob@example.com", "age":25},
    {"id":3, "name":"Charlie", "email":"charlie@example.com", "age":35}
  ]
}
JSON
  cli/target/universal/stage/bin/toon4s-cli --encode "$dir/budget.json" --stats --tokenizer o200k -o "$dir/out.toon" 2> "$dir/stats.txt" || {
    cat "$dir/stats.txt" >&2
    exit 1
  }
  cat "$dir/stats.txt"
  pct=$(awk -F"savings=" '"'"'/savings/ {split($2,a,"%"); print a[1]}'"'"' "$dir/stats.txt" | tail -1)
  echo "savings=$pct%"
  if [[ ! $pct =~ ^-?[0-9]+$ ]] || ! [ "$pct" -ge 20 ]; then
    echo "Missing, invalid or below-threshold savings (20%)" >&2
    exit 1
  fi
' _ "$tmp_dir"

run_step 'jmh / clean' sbt clean
run_step 'jmh / precompile' sbt -Dsbt.log.noformat=true jmh/jmh:compile
run_step 'jmh / heavy run (soft timeout)' env JMH_RESULT_FILE="$tmp_dir/jmh.json" ./scripts/jmh-heavy.sh
run_step 'jmh / summary' bash -euo pipefail -c '
  if [[ -f "$1" ]]; then
    echo "| Benchmark | Mode | Score | Units |"
    echo "| --- | --- | ---: | --- |"
    jq -r '"'"'.[] | "| " + (.benchmark | split(".") | last) + " | " + .mode + " | " + (.primaryMetric.score|tostring) + " | " + .primaryMetric.scoreUnit + " |"'"'"' "$1"
  else
    echo "No JMH JSON produced; skipping summary (same as CI)."
  fi
' _ "$tmp_dir/jmh.json"

# Catch workflow changes made while the commands were running.
check_workflow
echo
echo 'GREEN [all local checks pass]: Linux gates only. Windows and GitHub-hosted checks still require CI.'

"""Offline orchestration tests: no sbt builds, network, or GitHub writes."""
import json
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
FAKE_TOOL = """#!/usr/bin/env python3
import json, os, pathlib, sys, time
name = pathlib.Path(sys.argv[0]).name
args = sys.argv[1:]
line = [name, *args]
with open(os.environ["COMMAND_LOG"], "a") as f:
    f.write(json.dumps(line) + "\\n")
if name == "java":
    print(os.environ.get("FAKE_JAVA", 'openjdk version "21.0.13"'), file=sys.stderr)
    sys.exit(0)
if os.environ.get("DELAY_COMMAND") == "|".join(line):
    time.sleep(0.8)
if os.environ.get("FAIL_COMMAND") == "|".join(line):
    print("injected failure", file=sys.stderr)
    sys.exit(17)
if name == "jmh-heavy.sh":
    result_file = pathlib.Path(os.environ["JMH_RESULT_FILE"])
    if os.getenv("JMH_JSON") != "absent":
        result_file.write_text(os.getenv("JMH_JSON", '[{"benchmark":"test.decode","mode":"thrpt","primaryMetric":{"score":42,"scoreUnit":"ops/s"}}]'))
    if os.getenv("CHANGE_WORKFLOW"):
        with open(".github/workflows/ci.yml", "a") as f:
            f.write("\\n# changed")
if name == "toon4s-cli":
    print(os.getenv("BUDGET_STATS", "[stats] tokenizer=o200k savings=20%"), file=sys.stderr)
"""

EXPECTED = [
    ["java", "-version"],
    ["check-spec-fixtures-sync.sh"],
    ["sbt", "clean"],
    ["sbt", "clean", "scalafmtCheckAll"],
    ["sbt", "clean", "sparkIntegration/scalafixAll --check"],
    ["sbt", "clean", "+compile"],
    ["sbt", "clean", "core/mimaReportBinaryIssues", "sparkIntegration/mimaReportBinaryIssues"],
    ["sbt", "clean"],
    ["sbt", "-Dsbt.log.noformat=true", "++3.3.8", "test"],
    ["sbt", "clean"],
    ["sbt", "-Dsbt.log.noformat=true", "++2.13.18", "test"],
    ["sbt", "clean"],
    ["sbt", "-Dsbt.log.noformat=true", "-Dtoon4s.spark.version=3.5.0", "sparkIntegration/test"],
    ["sbt", "clean"],
    ["sbt", "-Dsbt.log.noformat=true", "-Dtoon4s.spark.version=4.0.1", "sparkIntegration/test"],
    ["sbt", "clean", "-Dsbt.log.noformat=true", "core/doc"],
    ["sbt", "-Dsbt.log.noformat=true", "sparkIntegration/doc"],
    ["sbt", "clean"],
    ["run-smoke.sh"],
    ["scala-cli", "run", "examples/scala-cli/quickstart.scala", "--server=false"],
    ["sbt", "clean"],
    ["sbt", "-Dsbt.log.noformat=true", "cli/stage"],
    ["toon4s-cli"],
    ["sbt", "clean"],
    ["sbt", "-Dsbt.log.noformat=true", "jmh/jmh:compile"],
    ["jmh-heavy.sh"],
]


class TestPreflight(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="toon preflight tests ")
        self.addCleanup(self.temp.cleanup)
        self.root = pathlib.Path(self.temp.name)
        self.repo = self.root / "test checkout"
        self.env = self.make_checkout(self.repo)

    def make_checkout(self, repo):
        for subdir in ("scripts", ".github/workflows", "bin", "smoke-tests",
                       "cli/target/universal/stage/bin"):
            (repo / subdir).mkdir(parents=True)
        shutil.copy2(ROOT / "scripts/ci-preflight.sh", repo / "scripts/ci-preflight.sh")
        shutil.copy2(ROOT / ".github/workflows/ci.yml", repo / ".github/workflows/ci.yml")
        for path in ("bin/java", "bin/sbt", "bin/scala-cli", "scripts/check-spec-fixtures-sync.sh",
                     "scripts/jmh-heavy.sh", "smoke-tests/run-smoke.sh",
                     "cli/target/universal/stage/bin/toon4s-cli"):
            file = repo / path
            file.write_text(FAKE_TOOL)
            file.chmod(0o755)
        env = os.environ.copy()
        env.pop("JAVA_HOME", None)
        env.update(HOME=str(self.root / "home"),
                   COMMAND_LOG=str(repo / "commands.jsonl"), PATH=f"{repo / 'bin'}:{env['PATH']}")
        return env

    def run_preflight(self, *args, **overrides):
        return subprocess.run(
            [str(self.repo / "scripts/ci-preflight.sh"), *args],
            cwd=self.root, env={**self.env, **overrides}, capture_output=True, text=True, timeout=20
        )

    def commands(self, repo=None):
        file = (repo or self.repo) / "commands.jsonl"
        return [json.loads(line) for line in file.read_text().splitlines()] if file.exists() else []

    def assert_red(self, result, label):
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn(f"RED [{label}", result.stderr)
        self.assertNotIn("GREEN [all local checks pass]", result.stdout)

    def test_all_gates_in_order_including_spaces_and_outside_checkout(self):
        result = self.run_preflight()
        self.assertEqual(result.returncode, 0, result.stderr)
        commands = self.commands()
        budget = commands[22]
        self.assertEqual(budget[0], "toon4s-cli")
        self.assertEqual(budget[1], "--encode")
        self.assertEqual(budget[3:7], ["--stats", "--tokenizer", "o200k", "-o"])
        self.assertEqual(pathlib.Path(budget[2]).parent, pathlib.Path(budget[7]).parent)
        self.assertFalse(pathlib.Path(budget[2]).parent.exists())
        commands[22] = ["toon4s-cli"]
        self.assertEqual(commands, EXPECTED)
        self.assertIn("GREEN [all local checks pass]: Linux gates only", result.stdout)
        self.assertIn("SKIP [test / Windows]", result.stdout)
        self.assertIn("SKIP [test-macos]", result.stdout)
        self.assertIn("| decode | thrpt | 42 | ops/s |", result.stdout)

    def test_workflow_check_only(self):
        result = self.run_preflight("--check-workflow")
        self.assertEqual(result.returncode, 0)
        self.assertIn("no build or test was run", result.stdout)
        self.assertEqual(self.commands(), [])

    def test_workflow_drift_rejects_new_job_matrix_commands_conditions_and_comments(self):
        workflow = self.repo / ".github/workflows/ci.yml"
        original = workflow.read_text()
        for mutated in [
            original + "\n  extra:\n    runs-on: ubuntu-latest\n",
            original.replace("scala: 3.3.8", "scala: 3.3.9"),
            original.replace("+compile", "+test"),
            original.replace("continue-on-error: true", "continue-on-error: false"),
            original + "\n# comment only",
        ]:
            with self.subTest(mutation=mutated[-70:]):
                workflow.write_text(mutated)
                self.assert_red(self.run_preflight("--check-workflow"), "workflow drift")
                self.assertEqual(self.commands(), [])
        workflow.unlink()
        self.assert_red(self.run_preflight("--check-workflow"), "workflow drift")

    def test_unknown_arguments(self):
        for args in [("--bogus",), ("--check-workflow", "extra"), ("--help", "extra"), ("",)]:
            with self.subTest(args=args):
                self.assertEqual(self.run_preflight(*args).returncode, 2)
        self.assertEqual(self.commands(), [])

    def test_missing_dependency(self):
        # Deliberately restricted PATH containing only the tools used up to the
        # missing-sbt check, so a real sbt installed on the host cannot pass.
        short_path = self.root / "short-path"
        short_path.mkdir()
        for name in ["bash", "dirname", "uname", "sha256sum", "flock", "git"]:
            (short_path / name).symlink_to(shutil.which(name))
        self.assert_red(self.run_preflight(PATH=str(short_path)), "prerequisites")
        self.assertEqual(self.commands(), [])

    def test_wrong_java_and_broken_java_home(self):
        for version in ['openjdk version "17"', 'openjdk version "210"', "unknown"]:
            self.assert_red(self.run_preflight(FAKE_JAVA=version), "prerequisites")
        self.assert_red(self.run_preflight(JAVA_HOME=str(self.root / "absent JDK")), "prerequisites")

    def test_all_distinct_gating_commands_fail_fast(self):
        # Repeated sbt clean invocations are equivalent for exit handling.
        steps = {
            1: "fixture-sync", 2: "quick-checks / clean workspace",
            3: "quick-checks / scalafmt", 4: "quick-checks / scalafix",
            5: "quick-checks / cross compile", 6: "quick-checks / MiMa",
            8: "test / Scala 3.3.8", 10: "test / Scala 2.13.18",
            12: "spark-compat / Spark 3.5.0", 14: "spark-compat / Spark 4.0.1",
            15: "scaladoc / core", 18: "smoke / CLI", 19: "smoke / published",
            21: "budget / build CLI", 24: "jmh / precompile", 25: "jmh / heavy run",
        }
        for idx, label in steps.items():
            with self.subTest(label=label):
                pathlib.Path(self.env["COMMAND_LOG"]).unlink(missing_ok=True)
                result = self.run_preflight(FAIL_COMMAND="|".join(EXPECTED[idx]))
                self.assert_red(result, label)
                self.assertEqual(result.returncode, 17)
                self.assertEqual(len(self.commands()), idx + 1)
                self.assertIn("injected failure", result.stderr)

    def test_spark_doc_advisory_does_not_mask_other_steps(self):
        result = self.run_preflight(FAIL_COMMAND="|".join(EXPECTED[16]))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("WARNING [scaladoc / spark-integration]", result.stderr)
        self.assertIn("GREEN [all local checks pass]", result.stdout)

    def test_budget_threshold_and_bad_stats(self):
        for stats in ["savings=19%", "savings=-1%", "no stats", "savings=x%", "savings=20.5%"]:
            with self.subTest(stats=stats):
                result = self.run_preflight(BUDGET_STATS=stats)
                self.assert_red(result, "budget / token savings")
                self.assertNotIn("RUN [jmh", result.stdout)
        for stats in ["savings=20%", "savings=21%", "savings=100%"]:
            with self.subTest(stats=stats):
                result = self.run_preflight(BUDGET_STATS=stats)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_jmh_bad_summary_and_absent_json(self):
        self.assert_red(self.run_preflight(JMH_JSON="not JSON"), "jmh / summary")
        result = self.run_preflight(JMH_JSON="absent")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("No JMH JSON produced", result.stdout)

    def test_workflow_change_during_run(self):
        self.assert_red(self.run_preflight(CHANGE_WORKFLOW="1"), "workflow drift")

    def test_interruption_releases_lock(self):
        proc = subprocess.Popen(
            [str(self.repo / "scripts/ci-preflight.sh")],
            cwd=self.root,
            env={**self.env, "DELAY_COMMAND": "|".join(EXPECTED[1])},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 3
            while len(self.commands()) < 2 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertGreaterEqual(len(self.commands()), 2)
            os.killpg(proc.pid, signal.SIGTERM)
            stdout, stderr = proc.communicate(timeout=10)
            self.assertNotEqual(proc.returncode, 0)
            self.assertNotIn("GREEN [all local checks pass]", stdout)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.communicate()
        result = self.run_preflight()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("Waiting for another", result.stdout)

    def test_real_jmh_helper_reaps_guard_and_preserves_default_and_custom_result(self):
        helper = self.repo / "scripts/jmh-heavy.sh"
        shutil.copy2(ROOT / "scripts/jmh-heavy.sh", helper)
        for custom in [None, "/tmp/toon-preflight-test-jmh.json"]:
            with self.subTest(custom=custom):
                env = self.env.copy()
                env.pop("JMH_RESULT_FILE", None)
                if custom:
                    env["JMH_RESULT_FILE"] = custom
                result = subprocess.run([str(helper)], cwd=self.root, env=env,
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                args = self.commands()[-1]
                self.assertEqual(args[0], "sbt")
                self.assertIn("-rff " + (custom or "/tmp/jmh.json"), args[2])
                result = subprocess.run([str(helper)], cwd=self.root,
                                        env={**env, "FAIL_COMMAND": "|".join(args)},
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 17, result.stderr)

    def test_jmh_fast_exit_race_repeated_with_inherited_lock_and_pipes(self):
        helper = self.repo / "scripts/jmh-heavy.sh"
        shutil.copy2(ROOT / "scripts/jmh-heavy.sh", helper)
        sbt = self.repo / "bin/sbt"
        sbt.write_text('#!/bin/sh\nexit "${FAKE_SBT_EXIT:-0}"\n')
        marker = self.root / "sleep-called"
        sleeper = self.repo / "bin/sleep"
        sleeper.write_text('#!/bin/sh\necho invoked >> "$SLEEP_MARKER"\nexec /bin/sleep 4\n')
        sleeper.chmod(0o755)
        lock = self.root / "actual-flock"
        for i in range(64):
            with self.subTest(attempt=i):
                expected_rc = 17 if i % 2 else 0
                env = {**self.env, "FAKE_SBT_EXIT": str(expected_rc), "SLEEP_MARKER": str(marker)}
                result = subprocess.run(
                    ["bash", "-c", 'exec 9>>"$1"; flock 9; exec "$2"', "_", str(lock), str(helper)],
                    cwd=self.root, env=env, capture_output=True, text=True, timeout=3
                )
                self.assertEqual(result.returncode, expected_rc, result.stderr)
                self.assertEqual(subprocess.run(["flock", "-n", str(lock), "true"]).returncode, 0)
        # The timer must be childless even if captured output and an inherited
        # flock FD would otherwise be kept open by a forked sleep.
        self.assertFalse(marker.exists())

    def test_processes_in_different_checkouts_serialize(self):
        second = self.root / "second checkout"
        env2 = self.make_checkout(second)
        proc = subprocess.Popen(
            [str(self.repo / "scripts/ci-preflight.sh")],
            cwd=self.root,
            env={**self.env, "DELAY_COMMAND": "|".join(EXPECTED[1])},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            deadline = time.monotonic() + 3
            while len(self.commands()) < 2 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertGreaterEqual(len(self.commands()), 2)
            proc2 = subprocess.run(
                [str(second / "scripts/ci-preflight.sh")],
                cwd=self.root, env=env2, capture_output=True, text=True, timeout=20
            )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertIn("Waiting for another toon4s preflight", proc2.stdout)
        finally:
            stdout, stderr = proc.communicate(timeout=20)
        self.assertEqual(proc.returncode, 0, stderr)
        self.assertIn("GREEN [all local checks pass]", stdout)


if __name__ == "__main__":
    unittest.main()

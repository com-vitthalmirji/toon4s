import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class LedgerTest(unittest.TestCase):
    def test_invalid_rows_never_emit_partial_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "docs").mkdir()
            (root / "scripts").mkdir()
            script = root / "scripts/claims.py"
            script.write_bytes(Path(__file__).with_name("claims.py").read_bytes())
            valid = "fixture | implemented | scripts/claims.py | local only"
            for row in [
                "missing | measured | absent.txt | local only",
                "typo | green | scripts/claims.py | local only",
                "no limit | executed | scripts/claims.py | ",
                "unsupported | verified | - | local only",
                valid,
            ]:
                with self.subTest(row=row):
                    (root / "docs/claims.md").write_text(
                        f"--- | --- | --- | ---\n{valid}\n{row}\n\nFooter\n"
                    )
                    proc = subprocess.run([sys.executable, script], capture_output=True)
                    self.assertNotEqual(proc.returncode, 0)
                    self.assertEqual(proc.stdout, b"")


if __name__ == "__main__":
    unittest.main()

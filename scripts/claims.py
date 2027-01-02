"""Validate the claims table before writing any JSON to stdout."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATES = {"implemented", "compiled", "executed", "verified", "measured", "deferred", "open"}


def claims(root):
    text = (root / "docs/claims.md").read_text(encoding="utf-8")
    _, table = text.split("--- | --- | --- | ---\n")
    table, footer = table.split("\n\n", 1)
    if "|" in footer:
        raise ValueError("unexpected rows outside the table")
    result = {}
    for line in table.splitlines():
        claim, state, source, limit = map(str.strip, line.split("|"))
        if not claim or claim in result or state not in STATES or not limit:
            raise ValueError(f"invalid claim: {line}")
        if state == "open":
            if source != "-":
                raise ValueError(f"open claim has evidence: {claim}")
        else:
            path = (root / source).resolve()
            if not path.is_relative_to(root) or not path.is_file():
                raise ValueError(f"missing or invalid evidence for {claim}: {source}")
        result[claim] = dict(status=state, source=None if state == "open" else source, limit=limit)
    if not result:
        raise ValueError("empty ledger")
    return result


if __name__ == "__main__":
    print(json.dumps(claims(ROOT), indent=2, ensure_ascii=False))

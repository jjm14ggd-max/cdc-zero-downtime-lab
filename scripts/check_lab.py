"""Static checks for the CDC lab — no PostgreSQL needed, nothing is executed.

Run:  python3 scripts/check_lab.py        (also run by .github/workflows/ci.yml)

Checks:
  1. every scripts/*.py file compiles (py_compile only — code is never run)
  2. every scripts/*.sh file parses (bash -n only — scripts are never run)
  3. every relative link in README.md points at a file that exists
  4. every results/**/*.json file parses as JSON
  5. no absolute home paths leak into results JSON (masking rule from labcfg.mask)
  6. every script named in README section 9 (directory listing) exists
  7. requirements.txt names psycopg and pgserver

Exit code 0 when everything passes, 1 otherwise, with one line per failure.
"""
from __future__ import annotations

import glob
import json
import os
import py_compile
import re
import subprocess
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAILURES: list[str] = []


def check(cond: bool, msg: str):
    if not cond:
        FAILURES.append(msg)


def main() -> int:
    # 1. Python files compile
    for path in sorted(glob.glob(os.path.join(REPO, "scripts", "*.py"))):
        try:
            py_compile.compile(path, doraise=True, quiet=1)
        except Exception as e:
            check(False, f"py_compile failed: {path}: {e}")

    # 2. Shell scripts parse (bash -n parses without executing)
    for path in sorted(glob.glob(os.path.join(REPO, "scripts", "*.sh"))):
        r = subprocess.run(["bash", "-n", path], capture_output=True, text=True)
        check(r.returncode == 0, f"bash -n failed: {path}: {r.stderr.strip()[:200]}")

    # 3. README relative links exist
    readme = os.path.join(REPO, "README.md")
    text = open(readme, encoding="utf-8").read()
    for m in re.finditer(r"\[[^\]]*\]\(([^)\s]+)\)", text):
        link = m.group(1)
        if link.startswith(("http://", "https://", "mailto:", "#")):
            continue
        target = link.split("#")[0]
        if target:
            check(os.path.exists(os.path.join(REPO, target)),
                  f"README link target missing: {link}")

    # 4 + 5. results JSON parses, no absolute home paths
    for path in sorted(glob.glob(os.path.join(REPO, "results", "**", "*.json"),
                                 recursive=True)):
        try:
            raw = open(path, encoding="utf-8").read()
            json.loads(raw)
        except Exception as e:
            check(False, f"results JSON invalid: {path}: {e}")
            continue
        check("/home/" not in raw and "/Users/" not in raw,
              f"absolute home path in results JSON: {path}")

    # 6. scripts named in the README directory listing exist
    for name in re.findall(r"── (\S+\.(?:py|sh|sql))\b", text):
        check(os.path.exists(os.path.join(REPO, "scripts", name)),
              f"README lists missing script: scripts/{name}")

    # 7. requirements.txt
    req = os.path.join(REPO, "requirements.txt")
    check(os.path.exists(req), "requirements.txt missing")
    if os.path.exists(req):
        body = open(req, encoding="utf-8").read()
        check("psycopg" in body, "requirements.txt does not name psycopg")
        check("pgserver" in body, "requirements.txt does not name pgserver")

    if FAILURES:
        print(f"{len(FAILURES)} check(s) failed:", file=sys.stderr)
        for f in FAILURES:
            print(f"  - {f}", file=sys.stderr)
        return 1
    print("check_lab: all static checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())

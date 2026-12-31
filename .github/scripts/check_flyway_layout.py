#!/usr/bin/env python3
"""Validate Flyway file naming for this medallion repo."""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SQL_ROOT = ROOT / "flyway" / "sql"

BRONZE_RE = re.compile(r"^V\d+(?:\.\d+)*__[a-z0-9_]+\.sql$")
REPEATABLE = {
    "02_silver": re.compile(r"^R__02_[a-z0-9_]+\.sql$"),
    "03_gold": re.compile(r"^R__03_[a-z0-9_]+\.sql$"),
    "04_semantic": re.compile(r"^R__04_[a-z0-9_]+\.sql$"),
}


def main() -> int:
    errors: list[str] = []
    if not SQL_ROOT.is_dir():
        print(f"Missing Flyway SQL directory: {SQL_ROOT}", file=sys.stderr)
        return 1

    bronze = SQL_ROOT / "01_bronze"
    if not bronze.is_dir():
        errors.append("Missing flyway/sql/01_bronze")
    else:
        bronze_files = sorted(p.name for p in bronze.glob("*.sql"))
        if not bronze_files:
            errors.append("flyway/sql/01_bronze has no SQL files")
        for name in bronze_files:
            if not BRONZE_RE.match(name):
                errors.append(
                    f"Bronze file must be versioned V...sql, found {bronze / name}"
                )

    for folder, pattern in REPEATABLE.items():
        path = SQL_ROOT / folder
        if not path.is_dir():
            errors.append(f"Missing flyway/sql/{folder}")
            continue
        files = sorted(p.name for p in path.glob("*.sql"))
        if not files:
            errors.append(f"flyway/sql/{folder} has no SQL files")
        for name in files:
            if name.startswith("V"):
                errors.append(
                    f"Downstream objects must use repeatable R__ files, found {path / name}"
                )
            elif not pattern.match(name):
                errors.append(
                    f"{folder} repeatable files must match {pattern.pattern}, found {path / name}"
                )

    allowed_dirs = {"01_bronze", *REPEATABLE}
    extra_dirs = sorted(
        p.name for p in SQL_ROOT.iterdir() if p.is_dir() and p.name not in allowed_dirs
    )
    for name in extra_dirs:
        errors.append(f"Unexpected Flyway folder: flyway/sql/{name}")

    if errors:
        print("Flyway layout check failed:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        return 1

    print("Flyway layout check passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Check that the documented Selenium states match what the scrapers import.

Usage:
    python tools/check_browser_docs.py
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRAPERS = ROOT / "scripts" / "state_scrapers"
STATES = SCRAPERS / "src" / "scrapers" / "us" / "states"
DOCS = [
    SCRAPERS / "README.md",
    SCRAPERS / "vaquill_pipeline" / "selenium_shim.py",
    ROOT / "requirements.txt",
]


def main() -> int:
    states = [d.name for d in STATES.iterdir() if d.is_dir() and d.name != "__pycache__"]
    selenium_import = re.compile(r"^\s*(?:from|import)\s+selenium\b", re.MULTILINE)
    actual = {
        path.parent.parent.name.upper()
        for path in STATES.glob("*/statutes/scrape*.py")
        if selenium_import.search(path.read_text(encoding="utf-8"))
    }

    errors = []
    for doc in DOCS:
        # The list may wrap onto the next line or end in "and XX".
        match = re.search(
            r"\b[A-Z]{2}(?:\s*(?:,\s*and\b|,|and\b)\s*[A-Z]{2}\b)+",
            doc.read_text(encoding="utf-8"),
        )
        documented = set(re.findall(r"\b[A-Z]{2}\b", match.group())) if match else set()
        if documented != actual:
            errors.append(
                f"{doc.relative_to(ROOT).as_posix()}: lists {sorted(documented)}, "
                f"but the scrapers that import selenium are {sorted(actual)}"
            )

    readme = DOCS[0].read_text(encoding="utf-8")
    for phrase in (f"({len(states)} states)", f"{len(states)} US states"):
        if phrase not in readme:
            errors.append(f"{DOCS[0].relative_to(ROOT).as_posix()}: expected to find {phrase!r}")

    print("\n".join(errors) or f"OK: {len(actual)} of {len(states)} states import selenium")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())

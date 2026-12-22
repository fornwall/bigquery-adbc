#!/usr/bin/env python3
"""Check that links to this repository's files and headings lead somewhere.

In Markdown these are relative links and links to `main` on GitHub. In other files they are links to
`main` and citations of a heading, such as `docs/DBT.md#statement-operations`.
"""

import functools
import os
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LISTED = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, text=True, check=True).stdout
FILES = [Path(name) for name in LISTED.split("\0")[:-1]]
TRACKED = {path for file in FILES for path in (file, *file.parents)}

FENCED = re.compile(r"^ *```.*?^ *```", re.DOTALL | re.MULTILINE)
MAIN = re.compile(r"https://github\.com/fornwall/bigquery-adbc/(?:blob|tree)/main/")
MARKDOWN_LINK = re.compile(r"\]\(([^)\s]+)|^\[[^\]]+\]: (\S+)", re.MULTILINE)
CITATION = re.compile(rf"({MAIN.pattern}[\w./#-]*[\w/]|[\w./-]+\.md#[\w-]+)")


def prose(file: Path) -> str:
    """The text of a Markdown file without its code blocks, but with as many lines."""
    text = (ROOT / file).read_text(encoding="utf-8")
    return FENCED.sub(lambda block: "\n" * block[0].count("\n"), text)


@functools.cache
def anchors(file: Path) -> set[str]:
    """The anchors that GitHub gives a Markdown file's headings."""
    found: set[str] = set()
    seen: Counter[str] = Counter()
    for heading in re.findall(r"^#+ +(.+)", prose(file), re.MULTILINE):
        title = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading).strip().lower()
        slug = re.sub(r"[^\w -]", "", title).replace(" ", "-")
        found.add(f"{slug}-{seen[slug]}" if seen[slug] else slug)
        seen[slug] += 1
    return found


def is_broken(directory: Path, file: Path, target: str) -> bool:
    path, _, anchor = MAIN.sub("/", target).partition("#")
    if ":" in path:
        return False  # Another site.
    linked = Path(os.path.normpath(path[1:] if path.startswith("/") else directory / path)) if path else file
    return linked not in TRACKED or bool(anchor and anchor not in anchors(linked))


def main() -> int:
    problems = 0
    for file in FILES:
        if file.suffix == ".md":
            text, links, directory = re.sub(r"`[^`\n]*`", "", prose(file)), MARKDOWN_LINK, file.parent
        else:
            text, links, directory = (ROOT / file).read_text(encoding="utf-8", errors="replace"), CITATION, Path()
        for link in links.finditer(text):
            if is_broken(directory, file, target := link[1] or link[2]):
                problems += 1
                print(f"{file}:{text.count(chr(10), 0, link.start()) + 1}: broken link {target}")
    print(f"{len(FILES)} files checked, {problems} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

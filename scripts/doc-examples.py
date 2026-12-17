#!/usr/bin/env python3
"""Run the Python examples of docs/protocols/*.md against a test server.

    RETP_DOC_URL=ws://127.0.0.1:9002 python scripts/doc-examples.py

Every page of `docs/protocols/` is read; the fenced blocks marked `python` are
extracted and run **in order, in one namespace per page** (a block may use what
the blocks before it defined). A page stops at its first block that raises, the
other pages still run, and the script exits 1 with the page, the block (its
number among the page's python blocks, and its line in the file) and the
traceback of each failure.

A block whose first non-blank line starts with `# doc-example: skip` is not run
(it needs data the test server lacks, or does something a test must not do). The
comment says why, on the same line or the lines under it, and stays in the page
for the reader.

The server is the one of `RETP_DOC_URL`; `RETP_DOC_TOKEN` is an optional bearer
token. The examples create and delete dataspaces named `docs-*`: point the script
at a scratch server, never at one that holds data you keep.

Modes:

    --pages DIR      read the pages of DIR instead of docs/protocols
    --check-syntax   only compile the blocks (no server, no retp needed)
    --self-test      run the script on a fabricated page and check that it
                     reports a block that raises (no server, no retp needed)

Only the standard library is used here; the blocks import `retp` themselves, so
install the wheel first.
"""

import argparse
import os
import re
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

SKIP_MARK = "# doc-example: skip"
DEFAULT_PAGES = Path(__file__).resolve().parent.parent / "docs" / "protocols"

OPENING = re.compile(r"^```(\S*)\s*$")
CLOSING = re.compile(r"^```\s*$")


class Block:
    """One python block of a page."""

    def __init__(self, number: int, line: int, source: str):
        self.number = number  # 1-based, among the page's python blocks
        self.line = line  # line of the block's first line of code, in the file
        self.source = source

    @property
    def skipped(self) -> bool:
        for text in self.source.splitlines():
            if text.strip():
                return text.strip().startswith(SKIP_MARK)
        return False


def blocks_of(text: str) -> list:
    """The python blocks of a Markdown text, in order. Blocks of any other
    language are left alone (what is inside them is not python)."""
    blocks = []
    language = None
    first = 0
    lines = []
    for number, text_line in enumerate(text.splitlines(), start=1):
        if language is None:
            opened = OPENING.match(text_line)
            if opened:
                language = opened.group(1)
                first = number + 1
                lines = []
        elif CLOSING.match(text_line):
            if language == "python":
                blocks.append(Block(len(blocks) + 1, first, "\n".join(lines) + "\n"))
            language = None
        else:
            lines.append(text_line)
    if language is not None:
        raise ValueError(f"a ```{language} block opened at line {first - 1} is never closed")
    return blocks


class Failure:
    def __init__(self, page: str, block: Block, error: BaseException):
        self.page = page
        self.block = block
        self.error = error
        self.trace = "".join(
            traceback.format_exception(type(error), error, error.__traceback__)
        )

    def report(self) -> str:
        shown = "\n".join("    " + line for line in self.block.source.rstrip().splitlines())
        return (
            f"FAIL {self.page}, block {self.block.number} (line {self.block.line}): "
            f"{type(self.error).__name__}: {self.error}\n"
            f"  the block:\n{shown}\n"
            f"  the traceback:\n"
            + "\n".join("    " + line for line in self.trace.rstrip().splitlines())
        )


def run_page(name: str, text: str, run: bool = True):
    """Run (or only compile) the blocks of one page. The first failure, or None."""
    namespace = {"__name__": "__doc_example__"}
    for block in blocks_of(text):
        if block.skipped:
            print(f"  skip  {name} block {block.number}")
            continue
        try:
            code = compile(block.source, f"{name} block {block.number} (line {block.line})", "exec")
            if run:
                exec(code, namespace)
        except BaseException as error:  # a block that exits or is interrupted fails too
            if isinstance(error, KeyboardInterrupt):
                raise
            print(f"  FAIL  {name} block {block.number}")
            return Failure(name, block, error)
        print(f"  ok    {name} block {block.number}")
    return None


def run_pages(directory: Path, run: bool = True) -> list:
    """Every page of `directory`, one namespace each. The failures, one per page at most."""
    pages = sorted(directory.glob("*.md"))
    if not pages:
        raise SystemExit(f"no page in {directory}")
    failures = []
    ran = 0
    # Examples may write files (a JSON Lines destination): in a scratch folder.
    with tempfile.TemporaryDirectory() as scratch:
        here = os.getcwd()
        os.chdir(scratch)
        try:
            for page in pages:
                text = page.read_text(encoding="utf-8")
                print(page.name)
                ran += sum(1 for block in blocks_of(text) if not block.skipped)
                failure = run_page(page.name, text, run)
                if failure:
                    failures.append(failure)
        finally:
            os.chdir(here)
    if not ran:
        raise SystemExit(f"no python block to run in {directory}")
    return failures


def self_test() -> int:
    """Run this script on a fabricated page that raises, and check that it says so."""
    good = (
        "# Good\n\n"
        "```python\nvalue = 1\n```\n\n"
        "```text\nraise RuntimeError('not python: must be ignored')\n```\n\n"
        "```python\n# doc-example: skip (needs data the test server lacks)\n"
        "raise RuntimeError('a skipped block must not run')\n```\n\n"
        "```python\nassert value == 1, 'the blocks of a page share one namespace'\n```\n"
    )
    bad = (
        "# Bad\n\n"
        "```python\nfine = True\n```\n\n"
        "```python\nraise ValueError('boom')\n```\n\n"
        "```python\nraise RuntimeError('a page stops at its first failure')\n```\n"
    )
    problems = []
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        (root / "good.md").write_text(good, encoding="utf-8")
        only_good = root / "only-good"
        only_good.mkdir()
        (only_good / "good.md").write_text(good, encoding="utf-8")
        (root / "bad.md").write_text(bad, encoding="utf-8")

        # In process: the failure is found, named, and is the right one.
        failures = run_pages(root)
        if [(f.page, f.block.number) for f in failures] != [("bad.md", 2)]:
            problems.append(f"expected the failure of bad.md block 2, got {[(f.page, f.block.number) for f in failures]}")
        elif "boom" not in failures[0].report():
            problems.append("the report does not quote the error")

        # As a program: exit status and what is written on stderr.
        env = dict(os.environ, RETP_DOC_URL="ws://unused.invalid")
        failing = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--pages", str(root)],
            env=env, capture_output=True, text=True,
        )
        if failing.returncode != 1:
            problems.append(f"a page that raises must exit 1, exited {failing.returncode}")
        for wanted in ("bad.md", "block 2", "boom"):
            if wanted not in failing.stderr:
                problems.append(f"stderr does not mention {wanted!r}")
        if "a page stops at its first failure" in failing.stderr:
            problems.append("the page went on after its first failure")
        passing = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--pages", str(only_good)],
            env=env, capture_output=True, text=True,
        )
        if passing.returncode != 0:
            problems.append(f"a page that does not raise must exit 0, exited {passing.returncode}: {passing.stderr}")

        # The script refuses to run without a server to run against.
        bare = {key: value for key, value in os.environ.items() if key != "RETP_DOC_URL"}
        unset = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--pages", str(only_good)],
            env=bare, capture_output=True, text=True,
        )
        if unset.returncode == 0:
            problems.append("a run without RETP_DOC_URL must fail")

    for problem in problems:
        print("SELF-TEST FAIL:", problem, file=sys.stderr)
    if problems:
        return 1
    print("self-test ok: a block that raises is reported, with its page and its number")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--pages", type=Path, default=DEFAULT_PAGES, help="the folder of pages")
    parser.add_argument("--check-syntax", action="store_true", help="compile the blocks, run nothing")
    parser.add_argument("--self-test", action="store_true", help="check that the script can fail")
    args = parser.parse_args(argv)

    if args.self_test:
        return self_test()
    if not args.check_syntax and not os.environ.get("RETP_DOC_URL"):
        print("RETP_DOC_URL is not set: give the URL of a scratch ETP server "
              "(for example ws://127.0.0.1:9002)", file=sys.stderr)
        return 2
    failures = run_pages(args.pages, run=not args.check_syntax)
    for failure in failures:
        print(failure.report(), file=sys.stderr)
    if failures:
        print(f"{len(failures)} page(s) failed", file=sys.stderr)
        return 1
    print("all examples ran" if not args.check_syntax else "all blocks compile")
    return 0


if __name__ == "__main__":
    sys.exit(main())

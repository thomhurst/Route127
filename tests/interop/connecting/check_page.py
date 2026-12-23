"""Checks that every program in docs/connecting.md is the tested one in this directory.

A code block with a title, such as `title="python/messages.py"`, must have the code of that file. When the file has lines with
`docs:start` and `docs:end`, the block has only the code between them. Each file must be on the page once.
"""

import re
import sys
import textwrap
from pathlib import Path

DIRECTORY = Path(__file__).resolve().parent
PAGE = DIRECTORY.parents[2] / "docs" / "connecting.md"
SUFFIXES = {".cs", ".go", ".java", ".mjs", ".py"}
BLOCK = re.compile(r"^```(\S*)([^\n]*)\n(.*?)^```$", re.MULTILINE | re.DOTALL)
PART = re.compile(r"^[^\n]*docs:start\n(.*?)^[^\n]*docs:end$", re.MULTILINE | re.DOTALL)


def read_example(path: Path) -> str:
    code = path.read_text(encoding="utf-8")
    parts = PART.findall(code)
    if code.count("docs:start") != len(parts) or code.count("docs:end") != len(parts):
        raise ValueError(f"{path.name}: each docs:start needs a docs:end")
    return "\n\n".join(textwrap.dedent(part).strip("\n") for part in parts) if parts else code.strip("\n")


def find_problems(page: str, directory: Path) -> list[str]:
    problems = []
    examples = {
        path.relative_to(directory).as_posix(): read_example(path)
        for path in sorted(directory.rglob("*"))
        if path.suffix in SUFFIXES and path.parent != directory
    }
    shown = []
    for language, options, code in BLOCK.findall(page):
        title = re.search(r'title="([^"]*)"', options)
        if title is None:
            # Commands, connection strings and the like.
            if language not in {"text", "shell", "xml", "yaml"}:
                problems.append(f"a block of {language or 'code'} has no title, so nothing tests it")
        elif title[1] not in examples:
            problems.append(f"{title[1]} does not exist")
        else:
            shown.append(title[1])
            if code.strip("\n") != examples[title[1]]:
                problems.append(f"{title[1]} differs from its block. The block must be:\n{examples[title[1]]}\n")
    problems += [f"{name} is on the page {shown.count(name)} times" for name in examples if shown.count(name) != 1]
    return problems


if __name__ == "__main__":
    found = find_problems(PAGE.read_text(encoding="utf-8"), DIRECTORY)
    for problem in found:
        print(f"docs/connecting.md: {problem}", file=sys.stderr)
    sys.exit(1 if found else 0)

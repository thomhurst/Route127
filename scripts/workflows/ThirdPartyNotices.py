"""Check that THIRD-PARTY-NOTICES.md lists every file that names the project it is adapted from.

Usage: ThirdPartyNotices.py [repository]

It looks for `Adapted from <owner>/<repository>` in every tracked file. The file must be in a directory that the entry of
that project names. An entry is a heading such as "### Name (`owner/repository`)", and names directories in backticks.
Material that is copied unchanged has no such text, so nothing checks its entry.
"""

import pathlib
import re
import subprocess
import sys

NOTICES = "THIRD-PARTY-NOTICES.md"
PROJECT = r"[\w.-]+/[\w.-]*\w"
# The second form is a header that names another project in the same sentence: "and from <owner>/<repository> at <commit>".
SOURCE = re.compile(rf"\badapted from ({PROJECT})|\bfrom ({PROJECT}) at [0-9a-f]{{40}}\b", re.IGNORECASE)
HEADER = re.compile(r"\W*Adapted from\b")
ENTRY = re.compile(rf"### .*\(`({PROJECT})`\)")


def read_entries(notices):
    """Return the directories that each entry names, by the project in lower case."""
    entries = {}
    directories = None
    in_licence = False
    for line in notices.splitlines():
        if line.startswith("```"):
            in_licence = not in_licence
        elif in_licence:
            continue
        elif line.startswith("#"):
            match = ENTRY.fullmatch(line.rstrip())
            directories = entries.setdefault(match[1].lower(), set()) if match else None
        elif directories is not None:
            directories.update(name.rstrip("/") for name in re.findall(r"`([^`]+)`", line))
    return entries


def find_problems(notices, files):
    """Return a line for each problem. `files` has the path and the text of each file."""
    entries = read_entries(notices)
    problems = []
    for path, text in files:
        for number, line in enumerate(text.splitlines(), 1):
            projects = [first or second for first, second in SOURCE.findall(line)]
            if not projects and HEADER.match(line):
                problems.append(f"{path}:{number}: the header does not say `Adapted from <owner>/<repository>`")
            for project in projects:
                directories = entries.get(project.lower())
                if directories is None:
                    problems.append(f"{path}:{number}: {NOTICES} has no entry for {project}")
                elif not any(str(parent) in directories for parent in pathlib.PurePosixPath(path).parents):
                    problems.append(f"{path}:{number}: the entry for {project} in {NOTICES} does not name the directory of this file")
    return problems


def read_files(repository):
    # The notices show an example of a header.
    paths = subprocess.run(["git", "-C", repository, "ls-files", "-z"], check=True, capture_output=True).stdout.decode().split("\0")
    for path in paths:
        file = pathlib.Path(repository, path)
        if path and path != NOTICES and file.is_file():
            yield path, file.read_bytes().decode(errors="replace")


def main(repository="."):
    notices = pathlib.Path(repository, NOTICES).read_text(encoding="utf-8")
    problems = find_problems(notices, read_files(repository))
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        print(f"{NOTICES} says how to write a header and an entry.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))

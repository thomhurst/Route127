"""Choose the version and the image tags of a release. docs/releasing.md describes the rules.

Usage: ReleaseTags.py validate <git tag>
         prints the version
       ReleaseTags.py draft <last git tag, or ''> <git tag of the draft, or ''>
         prints the git tag for the draft: one step above the last release, or the one that it has when that is higher
       ReleaseTags.py select <version> [--resume]
         reads the existing tags of the registry from standard input, one on each line, and prints the tags to move

A full version never moves, so `select` fails when it exists. `--resume` allows it, for a release that failed after
the version was published.
"""

import re
import sys

# https://semver.org without build metadata, because an image tag cannot contain `+`.
NUMBER = r"(?:0|[1-9][0-9]*)"
IDENTIFIER = r"(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
VERSION = re.compile(rf"({NUMBER})\.({NUMBER})\.({NUMBER})(-{IDENTIFIER}(?:\.{IDENTIFIER})*)?")


def parse(version):
    """Return ((major, minor, patch), is_prerelease), or None."""
    match = VERSION.fullmatch(version)
    if not match:
        return None
    return tuple(int(part) for part in match.groups()[:3]), match.group(4) is not None


def validate(git_tag):
    version = git_tag[1:]
    if not git_tag.startswith("v") or parse(version) is None:
        raise ValueError(f"{git_tag!r} is not a tag such as v1.2.3 or v1.3.0-rc.1")
    return version


def precedence(version):
    """Return a sort key for https://semver.org/#spec-item-11."""
    numbers, prerelease = parse(version)
    if not prerelease:
        return numbers, 1, ()
    identifiers = version.split("-", 1)[1].split(".")
    return numbers, 0, tuple((0, int(i), "") if i.isdecimal() else (1, 0, i) for i in identifiers)


def following(version):
    """Return 1.2.4 for 1.2.3, and 1.2.3-rc.2 for 1.2.3-rc.1."""
    (major, minor, patch), prerelease = parse(version)
    if not prerelease:
        return f"{major}.{minor}.{patch + 1}"
    head, _, last = version.rpartition(".")
    return f"{head}.{int(last) + 1}" if last.isdecimal() and "-" in head else f"{version}.1"


def draft(last_tag, draft_tag):
    suggested = following(validate(last_tag)) if last_tag else "0.1.0"
    try:
        current = validate(draft_tag)
    except ValueError:
        return f"v{suggested}"
    return f"v{max(suggested, current, key=precedence)}"


def select(version, existing, resume=False):
    parsed = parse(version)
    if parsed is None:
        raise ValueError(f"{version!r} is not a semantic version")
    if version in existing and not resume:
        raise ValueError(f"{version} is already published, and a full version never moves")
    numbers, prerelease = parsed
    if prerelease:
        return []

    published = [p[0] for p in map(parse, existing) if p and not p[1]]
    major, minor, _ = numbers

    def newest(length):
        return all(other <= numbers for other in published if other[:length] == numbers[:length])

    tags = []
    if newest(2):
        tags.append(f"{major}.{minor}")
    # Minor versions can break before 1.0, so there is no tag `0`.
    if major > 0 and newest(1):
        tags.append(f"{major}")
    if newest(0):
        tags.append("latest")
    return tags


def main(arguments):
    try:
        match arguments:
            case ["validate", git_tag]:
                print(validate(git_tag))
            case ["draft", last_tag, draft_tag]:
                print(draft(last_tag, draft_tag))
            case ["select", version, *rest] if rest in ([], ["--resume"]):
                print("\n".join(select(version, set(sys.stdin.read().split()), bool(rest))))
            case _:
                print(__doc__, file=sys.stderr)
                return 2
    except ValueError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

import pathlib
import subprocess
import sys
import tempfile
import unittest

from ThirdPartyNotices import find_problems, main

# In two parts, because the check reads this file too.
ADAPTED = "Adapted " + "from"
COMMIT = "0123456789abcdef0123456789abcdef01234567"
NOTICES = """# Third-party notices

A header is in `tests/Example`.

## Projects

### First project (`Owner/first`)

Test cases in `tests/One` and `tests/Two`.

```text
Licence of `tests/Licence`
### Not an entry (`Owner/licence`)
```

### Second project (`Owner/second.js`)

Patches in `tests/Patches/`.
"""


def check(path, *lines):
    return find_problems(NOTICES, [(path, "\n".join(lines))])


class ThirdPartyNoticesTests(unittest.TestCase):
    def test_accepts_a_file_in_a_directory_of_the_entry(self):
        self.assertEqual(check("tests/One/A.cs", f"// {ADAPTED} Owner/first at {COMMIT}"), [])
        self.assertEqual(check("tests/Two/Deep/er/A.py", f"# {ADAPTED} Owner/first at {COMMIT}"), [])

    def test_refuses_a_project_without_an_entry(self):
        self.assertEqual(
            check("tests/One/A.cs", "", f"// {ADAPTED} Owner/other at {COMMIT}"),
            ["tests/One/A.cs:2: THIRD-PARTY-NOTICES.md has no entry for Owner/other"])

    def test_refuses_a_directory_that_the_entry_does_not_name(self):
        expected = "the entry for Owner/first in THIRD-PARTY-NOTICES.md does not name the directory of this file"
        # Another entry names the first one. The second one only starts with the same letters.
        for path in ("tests/Patches/A.cs", "tests/OneMore/A.cs", "tests/A.cs", "A.cs"):
            self.assertEqual(check(path, f"// {ADAPTED} Owner/first at {COMMIT}"), [f"{path}:1: {expected}"])

    def test_ignores_what_is_not_in_an_entry(self):
        self.assertEqual(len(check("tests/Example/A.cs", f"// {ADAPTED} Owner/first at {COMMIT}")), 1)
        self.assertEqual(len(check("tests/Licence/A.cs", f"// {ADAPTED} Owner/first at {COMMIT}")), 1)
        self.assertEqual(len(check("tests/One/A.cs", f"// {ADAPTED} Owner/licence at {COMMIT}")), 1)

    def test_checks_every_header_of_a_file(self):
        problems = check(
            "tests/One/A.cs", f"// {ADAPTED} Owner/first at {COMMIT}", f"    // {ADAPTED} Owner/second.js at {COMMIT}")
        self.assertEqual([problem.split(": ")[0] for problem in problems], ["tests/One/A.cs:2"])

    def test_finds_other_forms_of_a_header(self):
        for line in (
            f"{ADAPTED} Owner/other at {COMMIT}",
            f"// The vectors are {ADAPTED.lower()} Owner/other at {COMMIT}",
            f"// and from Owner/other at {COMMIT}",
            f" * {ADAPTED} Owner/other.",
        ):
            self.assertEqual(
                check("tests/One/A.cs", line), ["tests/One/A.cs:1: THIRD-PARTY-NOTICES.md has no entry for Owner/other"], line)

    def test_refuses_a_header_that_does_not_name_the_project(self):
        for line in (f"// {ADAPTED} https://github.com/Owner/first", f"# {ADAPTED} the Python SDK", f"// {ADAPTED}"):
            self.assertEqual(len(check("tests/One/A.cs", line)), 1, line)

    def test_ignores_other_text(self):
        self.assertEqual(check("docs/a.md", f"Tests {ADAPTED.lower()} another project need a header.", "from a/b at once"), [])

    def test_reads_the_tracked_files_of_a_repository(self):
        with tempfile.TemporaryDirectory() as repository:
            subprocess.run(["git", "init", "--quiet", repository], check=True)
            path = pathlib.Path(repository, "tests", "Öne")
            path.mkdir(parents=True)
            pathlib.Path(repository, "THIRD-PARTY-NOTICES.md").write_text(f"{NOTICES}\n{ADAPTED} Owner/example\n", encoding="utf-8")
            (path / "a.bin").write_bytes(b"\xff\x00")
            (path / "A.cs").write_text(f"// {ADAPTED} Owner/first at {COMMIT}\n", encoding="utf-8")
            script = [sys.executable, "-B", str(pathlib.Path(__file__).with_name("ThirdPartyNotices.py")), repository]

            # Git does not track the file yet.
            self.assertEqual(main(repository), 0)
            subprocess.run(["git", "-C", repository, "add", "."], check=True)
            result = subprocess.run(script, capture_output=True, encoding="utf-8")

            self.assertEqual(result.returncode, 1)
            self.assertIn("A.cs:1: the entry for Owner/first", result.stderr)

    def test_this_repository_is_complete(self):
        self.assertEqual(main(str(pathlib.Path(__file__).parents[2])), 0)


if __name__ == "__main__":
    unittest.main()

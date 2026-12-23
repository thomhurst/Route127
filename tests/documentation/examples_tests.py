"""Tests examples.py. Run: python3 -B tests/documentation/examples_tests.py"""

import unittest

import examples

README = f"""# Title

## Quick start

```shell
docker run -d {examples.IMAGE}
```

## Next
"""
SWITCHING = f"""## Docker run

```diff
 docker run \\
-  old
+  {examples.IMAGE}
```

## Compose
"""


class ExamplesTests(unittest.TestCase):
    def problems(self, extra: str, ci: str = "") -> list[str]:
        return examples.find_problems({examples.README: README + extra, examples.SWITCHING: SWITCHING}, ci)

    def test_accepts_what_is_executed(self):
        self.assertEqual([], self.problems(""))

    def test_accepts_a_command_of_a_workflow(self):
        block = "```shell\ndotnet build\n```\n"
        self.assertEqual([], self.problems(block, "      - run: dotnet build --no-restore\n"))
        self.assertEqual(["README.md: nothing runs the command: dotnet build"], self.problems(block, "      - run: dotnet buildx\n"))

    def test_refuses_code_without_a_title(self):
        for language in ("yaml", "json", "csharp", "diff", ""):
            with self.subTest(language):
                self.assertEqual(1, len(self.problems(f"```{language}\n x\n```\n")))

    def test_compares_the_new_side_with_the_tested_file(self):
        code = examples.tested_example("compose/without-sql-server.yml")
        new = "\n".join("+" + line for line in code.splitlines())
        self.assertEqual([], self.problems(f'```diff title="compose/without-sql-server.yml"\n-old\n{new}\n```\n'))
        changed = new.replace("5672:5672", "5673:5672")
        self.assertNotEqual(new, changed)
        self.assertEqual(1, len(self.problems(f'```diff title="compose/without-sql-server.yml"\n{changed}\n```\n')))

    def test_refuses_a_title_without_a_file(self):
        self.assertEqual(["README.md: missing.yml does not exist"], self.problems('```yaml title="missing.yml"\na: 1\n```\n'))

    def test_refuses_another_image(self):
        self.assertEqual([], examples.find_wrong_images({"README.md": f"{examples.LOCAL_BUILD} {examples.IMAGE}"}))
        for image in ("route127-azure:local", "docker.io/tomhurst/route127-azure:latest", "ghcr.io/thomhurst/route127-azure:0.1.0"):
            with self.subTest(image):
                self.assertEqual(1, len(examples.find_wrong_images({"README.md": image})))

    def test_checks_a_name_without_a_tag(self):
        for image in ("ghcr.io/thomhurst/route127-azure", "docker.io/tomhurst/route127-azure"):
            with self.subTest(image):
                self.assertEqual([], examples.find_wrong_images({"docs/aspire.md": f"`{image}`"}))
        for image in ("ghcr.io/tomhurst/route127-azure", "docker.io/thomhurst/route127-azure"):
            with self.subTest(image):
                self.assertEqual(1, len(examples.find_wrong_images({"docs/aspire.md": f"`{image}`"})))

    def test_accepts_another_image_only_on_the_page_that_explains_it(self):
        for page, image in examples.OTHER_IMAGES.items():
            with self.subTest(page):
                self.assertEqual([], examples.find_wrong_images({page: image}))
                self.assertEqual(1, len(examples.find_wrong_images({"README.md": image})))

    def test_pins_the_sdk(self):
        self.assertEqual(
            f"dotnet add package A --version {examples.sdk_version()}", examples.for_test("dotnet add package A", "test:1", "mine")
        )

    def test_changes_what_a_run_would_share(self):
        self.assertEqual(
            "docker run --name mine -p 127.0.0.1::5672 -p 127.0.0.1::5300 test:1\ndocker stop mine",
            examples.for_test(
                f"docker run --name route127 -p 5672:5672 -p 5300:5300 {examples.IMAGE}\ndocker stop route127", "test:1", "mine"
            ),
        )
        self.assertEqual("sb://127.0.0.1:49153;", examples.program_for_test("sb://localhost:5672;", "127.0.0.1:49153"))

    def test_refuses_to_run_what_it_cannot_change(self):
        for options in ("-p 5672:5672 -p 5300:5300", "--name route127 -p 5672:5672", "--name route127 -p 5673:5672 -p 5300:5300"):
            with self.subTest(options), self.assertRaises(ValueError):
                examples.for_test(f"docker run {options} {examples.IMAGE}", "test:1", "mine")
        with self.assertRaises(ValueError):
            examples.program_for_test("sb://localhost:5673;", "127.0.0.1:49153")

    def test_refuses_a_line_that_is_not_part_of_a_diff(self):
        with self.assertRaises(ValueError):
            examples.after("+new\nold")


if __name__ == "__main__":
    unittest.main()

import unittest
from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / ".github/workflows"
BUILD_TEST = "./.github/workflows/build-test.yml"


def load(name):
    # BaseLoader keeps GitHub's `on` key and leaves every scalar a string.
    return yaml.load((WORKFLOWS / name).read_text(encoding="utf-8"), Loader=yaml.BaseLoader)


class MainWorkflowTests(unittest.TestCase):
    def test_every_push_to_main_starts_a_run(self):
        # A path filter, or a group that cancels runs, would leave commits without a result.
        workflow = load("main.yml")
        self.assertEqual(workflow["on"]["push"], {"branches": ["main"]})
        self.assertNotIn("concurrency", workflow)

    def test_main_builds_and_tests_the_solution_without_native_aot(self):
        self.assertEqual(load("main.yml")["jobs"], {"build-test": {"uses": BUILD_TEST, "with": {"aot": "false"}}})
        jobs = load("build-test.yml")["jobs"]
        self.assertNotIn("if", jobs["build-test"])
        self.assertEqual(jobs["aot"]["if"], "inputs.aot")

    def test_pull_requests_and_releases_still_run_native_aot(self):
        self.assertEqual(load("build-test.yml")["on"]["workflow_call"]["inputs"]["aot"]["default"], "true")
        for name in ("ci.yml", "release.yml"):
            with self.subTest(name):
                job = load(name)["jobs"]["build-test"]
                self.assertEqual(job["uses"], BUILD_TEST)
                self.assertNotIn("with", job)


if __name__ == "__main__":
    unittest.main()

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

from PrWorkflowGate import evaluate

PATH = ".github/workflows/performance.yml"
WORKFLOW = Path(__file__).resolve().parents[2] / PATH

# As in DisarmAutoMergeTests.py: on Windows, a bare "bash" can start WSL.
BASH = shutil.which("bash")


class PerformanceWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.load(WORKFLOW.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
        self.jobs = self.workflow["jobs"]

    def decide(self, *changed, force=False, skip=False, merge=True):
        """Run the step on a repository whose last commit changes the given files. Returns the exit code and the output."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, output = root / "repo", root / "output"
            repo.mkdir()
            output.touch()
            environment = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
            environment.update(
                GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                GIT_AUTHOR_NAME="test", GIT_AUTHOR_EMAIL="test@example.com",
                GIT_COMMITTER_NAME="test", GIT_COMMITTER_EMAIL="test@example.com",
                FORCE=str(force).lower(), SKIP=str(skip).lower(),
                GITHUB_OUTPUT=output.as_posix(), GITHUB_STEP_SUMMARY=(root / "summary").as_posix())

            def git(*arguments):
                subprocess.run(["git", *arguments], cwd=repo, env=environment, check=True, capture_output=True)

            git("init")
            git("commit", "--allow-empty", "-m", "base")
            if merge:
                for name in changed:
                    path = repo / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("changed")
                git("add", "--all", "--force")
                git("commit", "--allow-empty", "-m", "change")
            step = next(step for step in self.jobs["decide"]["steps"] if step.get("id") == "decide")
            result = subprocess.run([BASH, "-e", "-c", step["run"]], cwd=repo, env=environment, capture_output=True, text=True)
            return result.returncode, output.read_text().strip()

    @unittest.skipUnless(BASH, "bash is required")
    def test_compares_a_change_to_the_server(self):
        for name in ["src/Route127.Azure.Broker/Broker.cs", "src/Route127.Azure/Route127.Azure.csproj", "docker/Dockerfile",
                     "docker/Config.json", "Directory.Build.props", "Directory.Packages.props", "global.json",
                     "nuget.config", ".dockerignore", PATH]:
            with self.subTest(name=name):
                self.assertEqual(self.decide(name), (0, "compare=true"))
        self.assertEqual(self.decide("docs/a.md", "src/A/A.cs"), (0, "compare=true"))

    @unittest.skipUnless(BASH, "bash is required")
    def test_does_not_compare_other_changes(self):
        for name in ["docs/performance.md", "README.md", "tests/A/A.cs", "tests/Directory.Build.props", "tests/src/A.cs",
                     "bench/Load/Program.cs", "docker/test.sh", "src/Route127.Azure/README.md",
                     "src/Route127.Azure/PublicAPI.Unshipped.txt", "src/ContainerPackages/ServerImage.cs",
                     "src/Route127.Azure.Aspire.Hosting/A.cs", "src/Route127.Azure.Testcontainers/A.cs"]:
            with self.subTest(name=name):
                self.assertEqual(self.decide(name), (0, "compare=false"))

    @unittest.skipUnless(BASH, "bash is required")
    def test_labels_decide_before_the_files(self):
        self.assertEqual(self.decide("docs/a.md", force=True), (0, "compare=true"))
        self.assertEqual(self.decide("src/A/A.cs", skip=True), (0, "compare=false"))
        self.assertEqual(self.decide("src/A/A.cs", force=True, skip=True), (0, "compare=false"))

    @unittest.skipUnless(BASH, "bash is required")
    def test_fails_when_the_base_is_missing(self):
        code, output = self.decide(merge=False)
        self.assertNotEqual(code, 0)
        self.assertEqual(output, "")

    def test_only_the_decision_starts_the_comparison(self):
        self.assertNotIn("paths", self.workflow["on"]["pull_request"])
        self.assertIn("github.event.pull_request.draft == false", self.jobs["decide"]["if"])
        self.assertEqual(self.jobs["compare"]["needs"], "decide")
        self.assertEqual(self.jobs["compare"]["if"], "needs.decide.outputs.compare == 'true'")

    def test_only_the_two_labels_restart_the_check(self):
        types = self.workflow["on"]["pull_request"]["types"]
        self.assertIn("labeled", types)
        self.assertIn("unlabeled", types)
        relevant = """contains(fromJSON('["performance", "performance-skip"]'), github.event.label.name)"""
        self.assertIn(f"(!github.event.label || {relevant})", self.jobs["decide"]["if"])
        self.assertIn(f"github.event.label && !{relevant} && github.run_id", self.workflow["concurrency"]["group"])

    def test_ci_passed_waits_for_the_comparison_and_fails_with_it(self):
        run = {"path": PATH, "event": "pull_request", "id": 1}
        for status, conclusion, expected in [("in_progress", None, (1, 0)), ("completed", "failure", (0, 1)),
                                             ("completed", "success", (0, 0))]:
            with self.subTest(status=status, conclusion=conclusion):
                pending, failed = evaluate([dict(run, status=status, conclusion=conclusion)], ".github/workflows/ci.yml")
                self.assertEqual((len(pending), len(failed)), expected)


if __name__ == "__main__":
    unittest.main()

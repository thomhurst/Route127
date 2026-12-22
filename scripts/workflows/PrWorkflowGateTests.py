import unittest

from PrWorkflowGate import evaluate

OWN = ".github/workflows/ci.yml"


def run(path, conclusion="success", status="completed", created="2026-01-01T00:00:00Z", run_id=1, event="pull_request"):
    return {"path": f".github/workflows/{path}", "name": path, "event": event, "status": status,
            "conclusion": conclusion, "created_at": created, "id": run_id}


class PrWorkflowGateTests(unittest.TestCase):
    def test_passing_runs_pass(self):
        runs = [run("interop.yml"), run("claude-code-review.yml", event="pull_request_target"), run("docs.yml", "neutral")]
        self.assertEqual(evaluate(runs, OWN), ([], []))

    def test_failure_cancellation_and_timeout_fail(self):
        runs = [run("interop.yml", "failure"), run("docs.yml", "cancelled"), run("interop-java.yml", "timed_out")]
        pending, failed = evaluate(runs, OWN)
        self.assertEqual((pending, len(failed)), ([], 3))

    def test_queued_or_running_runs_are_pending(self):
        pending, failed = evaluate([run("interop.yml", None, "in_progress"), run("docs.yml", None, "queued")], OWN)
        self.assertEqual((len(pending), failed), (2, []))

    def test_newest_run_per_workflow_decides(self):
        older_failure = run("interop.yml", "failure", created="2026-01-01T00:00:00Z", run_id=1)
        newer_success = run("interop.yml", "success", created="2026-01-01T01:00:00Z", run_id=2)
        self.assertEqual(evaluate([newer_success, older_failure], OWN), ([], []))
        newest_failure = run("interop.yml", "failure", created="2026-01-01T02:00:00Z", run_id=3)
        self.assertEqual(len(evaluate([older_failure, newer_success, newest_failure], OWN)[1]), 1)

    def test_skipped_run_does_not_hide_an_earlier_failure(self):
        runs = [run("interop.yml", "failure", created="2026-01-01T00:00:00Z", run_id=1),
                run("interop.yml", "skipped", created="2026-01-01T01:00:00Z", run_id=2)]
        self.assertEqual(len(evaluate(runs, OWN)[1]), 1)

    def test_skipped_draft_run_does_not_pass_for_the_ready_run(self):
        runs = [run("interop.yml", "skipped", created="2026-01-01T00:00:00Z", run_id=1),
                run("interop.yml", None, "in_progress", created="2026-01-01T01:00:00Z", run_id=2)]
        self.assertEqual(len(evaluate(runs, OWN)[0]), 1)

    def test_only_skipped_runs_mean_the_workflow_did_not_apply(self):
        self.assertEqual(evaluate([run("docs.yml", "skipped")], OWN), ([], []))

    def test_own_workflow_and_other_events_are_ignored(self):
        runs = [run("ci.yml", "failure"), run("claude.yml", "failure", event="issue_comment")]
        self.assertEqual(evaluate(runs, OWN), ([], []))

    def test_regular_pull_request_workflow_with_yaml_extension_counts(self):
        self.assertEqual(evaluate([run("docs.yaml", "failure")], OWN),
                         ([], ["docs.yaml (1): failure"]))

    def test_claude_review_does_not_gate_ci(self):
        for status, conclusion in [("completed", "startup_failure"), ("completed", "failure"), ("in_progress", None)]:
            with self.subTest(status=status, conclusion=conclusion):
                review = run("claude-code-review.yml", conclusion, status, event="pull_request_target")
                self.assertEqual(evaluate([review], OWN), ([], []))

    def test_other_pull_request_target_startup_failures_still_block_ci(self):
        other = run("other.yml", "startup_failure", event="pull_request_target")
        self.assertEqual(evaluate([other], OWN), ([], ["other.yml (1): startup_failure"]))


if __name__ == "__main__":
    unittest.main()

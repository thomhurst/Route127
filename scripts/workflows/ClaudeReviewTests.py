import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ClaudeReview import REVIEW_HELPER, post_review


def result(review, is_error=False):
    return {"type": "result", "subtype": "success", "is_error": is_error, "structured_output": review}


class ClaudeReviewTests(unittest.TestCase):
    def publish(self, messages):
        with tempfile.TemporaryDirectory() as directory:
            execution = Path(directory) / "execution.json"
            execution.write_text(json.dumps(messages), encoding="utf-8")
            with patch("ClaudeReview.subprocess.run") as helper, contextlib.redirect_stdout(io.StringIO()) as stdout:
                helper.return_value.returncode = 0
                status = post_review(execution)
            return status, helper, stdout.getvalue()

    def test_posts_markdown_as_one_literal_argument_with_one_verdict(self):
        body = "```sh\nprintf '%s\\n' \"$(example)\"\n```"
        for verdict in ("CLEAR", "BLOCKING"):
            with self.subTest(verdict=verdict):
                status, helper, output = self.publish([result({"body": body, "verdict": verdict})])
                self.assertEqual(status, 0)
                helper.assert_called_once_with([str(REVIEW_HELPER), f"{body}\n\n<!-- REVIEW_VERDICT: {verdict} -->"])
                self.assertEqual(output, "")

    def test_removes_copied_marker_lines_before_adding_the_verdict(self):
        head = "a" * 40
        for body, expected in (
            ("Review\n\n<!-- REVIEW_VERDICT: BLOCKING -->", "Review"),
            ("Review\n<!-- REVIEW_VERDICT: BLOCKING -->\nMore\n  <!--review_verdict : blocking-->  \n", "Review\nMore"),
            ("Review\r\n<!-- REVIEW_VERDICT: BLOCKING -->\r\nMore", "Review\r\nMore"),
            ("Review\n<!--\nREVIEW_VERDICT: BLOCKING\n-->\nMore", "Review\nMore"),
            (f"Review\n\n<!-- REVIEW_VERDICT: BLOCKING -->\n\n<!-- claude-code-review -->\n<!-- REVIEW_HEAD_SHA: {head} -->",
             "Review"),
            (f"<!-- Claude-Code-Review -->\n<!-- review_head_sha: {head} -->\nReview", "Review"),
            ("The REVIEW_VERDICT and REVIEW_HEAD_SHA markers are missing.",
             "The REVIEW_VERDICT and REVIEW_HEAD_SHA markers are missing."),
        ):
            with self.subTest(body=body):
                status, helper, output = self.publish([result({"body": body, "verdict": "BLOCKING"})])
                self.assertEqual(status, 0)
                helper.assert_called_once_with(
                    [str(REVIEW_HELPER), f"{expected}\n\n<!-- REVIEW_VERDICT: BLOCKING -->"])
                self.assertEqual(output, "")

    def test_rejects_missing_or_invalid_output_without_logging_review_content(self):
        empty = "the body is missing or empty"
        verdict = "is not CLEAR or BLOCKING"
        contradiction = "a REVIEW_VERDICT marker in the body contradicts the verdict"
        leftover = "the body contains an inline or malformed REVIEW_VERDICT marker"
        for review, message in (
            (None, "did not return a structured review"),
            ({"verdict": "CLEAR"}, empty),
            ({"body": ["private review"], "verdict": "CLEAR"}, empty),
            ({"body": " ", "verdict": "CLEAR"}, empty),
            ({"body": "private review\0", "verdict": "CLEAR"}, "the body contains a NUL character"),
            ({"body": "private review\n<!-- review_verdict: BLOCKING -->", "verdict": "CLEAR"},
             contradiction),
            ({"body": "private review\n<!-- REVIEW_VERDICT: CLEAR -->\n<!-- REVIEW_VERDICT: BLOCKING -->", "verdict": "CLEAR"},
             contradiction),
            ({"body": "private review\n<!-- REVIEW_VERDICT: CLEAR -->", "verdict": "BLOCKING"}, contradiction),
            ({"body": "private review\n<!-- REVIEW_VERDICT: APPROVED -->", "verdict": "CLEAR"}, leftover),
            ({"body": "private review: `<!-- REVIEW_VERDICT: BLOCKING -->`", "verdict": "CLEAR"}, leftover),
            # Removing the inner line would join the outer lines into a verdict marker.
            ({"body": "private review\n<!--\n<!-- claude-code-review -->\nREVIEW_VERDICT: BLOCKING -->", "verdict": "CLEAR"},
             leftover),
            ({"body": "<!-- REVIEW_VERDICT: CLEAR -->\n<!-- claude-code-review -->", "verdict": "CLEAR"}, empty),
            ({"body": "private review"}, f"the verdict {verdict}"),
            ({"body": "private review", "verdict": ["CLEAR"]}, f"the verdict {verdict}"),
            ({"body": "private review", "verdict": "APPROVED"}, f"the verdict (APPROVED) {verdict}"),
            ({"body": "private review", "verdict": "private review"}, f"the verdict {verdict}"),
            ({"body": "private review", "verdict": "x\n::warning::y"}, f"the verdict {verdict}"),
        ):
            with self.subTest(review=review):
                status, helper, output = self.publish([result(review)])
                self.assertEqual(status, 1)
                helper.assert_not_called()
                self.assertIn(message, output)
                self.assertEqual(len(output.splitlines()), 1)
                self.assertNotIn("private review", output)

    def test_rejects_failed_or_missing_terminal_result(self):
        for messages in ([], [result({"body": "Review", "verdict": "CLEAR"}, is_error=True)]):
            with self.subTest(messages=messages):
                status, helper, _ = self.publish(messages)
                self.assertEqual(status, 1)
                helper.assert_not_called()


if __name__ == "__main__":
    unittest.main()

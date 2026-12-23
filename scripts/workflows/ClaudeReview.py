"""Publish Claude's structured review through the trusted review helper."""

import os
import re
import subprocess
from pathlib import Path

from ClaudeFailure import last_result, read_execution_messages


REVIEW_HELPER = Path(__file__).resolve().parents[2] / ".github/scripts/pr-review-comment.sh"
VERDICT_MARKER = re.compile(r"<!--\s*REVIEW_VERDICT\s*:", re.IGNORECASE)
# The markers that end a published review. Claude reads earlier reviews and sometimes copies them.
# As in the merge gate, a marker takes up whole lines and its whitespace can include line breaks.
MARKER_LINES = re.compile(
    r"^[ \t]*<!--\s*(?:REVIEW_VERDICT\s*:\s*(?P<verdict>CLEAR|BLOCKING)|REVIEW_HEAD_SHA\s*:\s*[0-9a-f]+|claude-code-review)"
    r"\s*-->[ \t\r]*(?:\n|\Z)",
    re.IGNORECASE | re.MULTILINE)
SHORT_WORD = re.compile(r"[A-Za-z_-]{1,20}")


def without_markers(body):
    """Remove the marker lines that Claude copied. The workflow adds its own."""
    return MARKER_LINES.sub("", body).rstrip()


def rejection(body, verdict):
    """Return which rule rejects the review, or None. Never include the body: the log is public."""
    if not isinstance(body, str) or not without_markers(body):
        return "the body is missing or empty"
    if "\0" in body:
        return "the body contains a NUL character"
    if verdict not in ("CLEAR", "BLOCKING"):
        # Print only a short plain word, so a misplaced review or a workflow command cannot reach the log.
        shown = f" ({verdict})" if isinstance(verdict, str) and SHORT_WORD.fullmatch(verdict) else ""
        return f"the verdict{shown} is not CLEAR or BLOCKING"
    # Never publish a review as CLEAR when its own text says BLOCKING.
    if any(marker["verdict"] and marker["verdict"].upper() != verdict for marker in MARKER_LINES.finditer(body)):
        return "a REVIEW_VERDICT marker in the body contradicts the verdict"
    # Check what is left, because removing a line can join the lines around it into a marker.
    if VERDICT_MARKER.search(without_markers(body)):
        return "the body contains an inline or malformed REVIEW_VERDICT marker"
    return None


def post_review(execution):
    result = last_result(read_execution_messages(execution))
    if result is None or result.get("subtype") != "success" or result.get("is_error") is not False:
        print("::error::Claude did not complete a review.")
        return 1

    review = result.get("structured_output")
    if not isinstance(review, dict):
        print("::error::Claude did not return a structured review.")
        return 1

    body = review.get("body")
    verdict = review.get("verdict")
    reason = rejection(body, verdict)
    if reason:
        print(f"::error::Claude returned an invalid review: {reason}.")
        return 1

    # Pass the markdown as one argument. Shell syntax inside it is review text.
    try:
        completed = subprocess.run([str(REVIEW_HELPER), f"{without_markers(body)}\n\n<!-- REVIEW_VERDICT: {verdict} -->"])
    except (OSError, UnicodeError):
        print("::error::Unable to invoke the review helper.")
        return 1
    return completed.returncode


if __name__ == "__main__":
    raise SystemExit(post_review(Path(os.environ.get("CLAUDE_EXECUTION_FILE", ""))))

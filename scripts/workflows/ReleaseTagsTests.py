import unittest

from ReleaseTags import draft, precedence, select, validate


class ReleaseTagsTests(unittest.TestCase):
    def test_first_release(self):
        self.assertEqual(select("1.2.3", set()), ["1.2", "1", "latest"])

    def test_patch_on_the_newest_line(self):
        self.assertEqual(select("1.2.4", {"1.2.3", "1.2", "1", "latest"}), ["1.2", "1", "latest"])

    def test_versions_compare_as_numbers(self):
        self.assertEqual(select("1.10.0", {"1.9.0"}), ["1.10", "1", "latest"])

    def test_patch_on_an_old_minor_moves_only_that_minor(self):
        self.assertEqual(select("1.2.4", {"1.2.3", "1.3.0"}), ["1.2"])

    def test_patch_on_an_old_major_does_not_move_latest(self):
        self.assertEqual(select("1.3.1", {"1.3.0", "2.0.0"}), ["1.3", "1"])

    def test_older_patch_moves_nothing(self):
        self.assertEqual(select("1.2.3", {"1.2.4"}), [])

    def test_prerelease_moves_nothing(self):
        self.assertEqual(select("1.3.0-rc.1", {"1.2.3"}), [])

    def test_existing_prerelease_does_not_hold_back_a_release(self):
        self.assertEqual(select("1.3.0", {"1.2.3", "2.0.0-rc.1"}), ["1.3", "1", "latest"])

    def test_no_major_tag_before_1_0(self):
        self.assertEqual(select("0.4.0", {"0.3.0"}), ["0.4", "latest"])

    def test_existing_version_is_rejected(self):
        for version in ("1.2.3", "1.3.0-rc.1"):
            with self.assertRaises(ValueError):
                select(version, {version})

    def test_resume_allows_the_existing_version(self):
        self.assertEqual(select("1.2.3", {"1.2.3"}, resume=True), ["1.2", "1", "latest"])
        self.assertEqual(select("1.2.3", {"1.2.3", "1.3.0"}, resume=True), ["1.2"])

    def test_draft_is_one_step_above_the_last_release(self):
        for last, expected in {"": "v0.1.0", "v0.1.0": "v0.1.1", "v1.9.9": "v1.9.10", "v1.0.0-rc.9": "v1.0.0-rc.10",
                               "v1.0.0-rc": "v1.0.0-rc.1"}.items():
            self.assertEqual(draft(last, ""), expected)

    def test_draft_keeps_only_a_higher_version(self):
        for current, expected in {"v1.3.0": "v1.3.0", "v2.0.0-rc.1": "v2.0.0-rc.1", "v1.2.4": "v1.2.4",
                                  "v1.2.3": "v1.2.4", "v1.2.4-rc.1": "v1.2.4", "next": "v1.2.4"}.items():
            self.assertEqual(draft("v1.2.3", current), expected)

    def test_draft_rejects_a_last_release_that_is_not_a_version(self):
        with self.assertRaises(ValueError):
            draft("nightly", "")

    def test_precedence_of_the_specification(self):
        versions = ["1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta", "1.0.0-beta.2", "1.0.0-beta.11",
                    "1.0.0-rc.1", "1.0.0", "1.0.1"]
        self.assertEqual(sorted(reversed(versions), key=precedence), versions)

    def test_valid_git_tags(self):
        for tag in ("v1.2.3", "v0.4.0", "v1.3.0-rc.1", "v1.0.0-0a.b-c"):
            self.assertEqual(validate(tag), tag[1:])

    def test_invalid_git_tags(self):
        for tag in ("1.2.3", "v1.2", "v01.2.3", "v1.2.3-", "v1.2.3-01", "v1.2.3+build", "v1.2.3\n", "vnext", ""):
            with self.assertRaises(ValueError, msg=tag):
                validate(tag)


if __name__ == "__main__":
    unittest.main()

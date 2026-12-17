"""Tests that Tier C's release jobs check what a tag's release build runs, and that /cut-release reads them.

On a `v*` tag, the `macos` and `windows` jobs of ci.yml install their tools with taiki-e/install-action, and
off a tag they skip that step. Tier C's `macos-release` and `windows-release` jobs are the only run of that
step before a tag, so a tool or an install-action release that only the tag uses fails first on the tag, and
the tag costs its version. /cut-release runs check-tier-c-release.sh on those jobs before it tags, and keeps
the commit it tags with the draft base and run that go with it, so that a resumed release checks the same
commit.

Usage: python3 -I .github/scripts/tier-c-release.test.py
"""

import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
CI = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
TIER_C = (ROOT / ".github" / "workflows" / "tier-c.yml").read_text()
RUNBOOK = (ROOT / ".claude" / "skills" / "cut-release" / "SKILL.md").read_text()

# Each Tier C release job, and the job of ci.yml that builds the same release on a tag.
RELEASE_JOBS = {"macos-release": "macos", "windows-release": "windows"}
CHECK = "bash .github/scripts/check-tier-c-release.sh MERGE_SHA"
CANDIDATE_LINE = "Tag candidate: <MERGE_SHA>, draft base <DRAFT_BASE>, tier-c run <TIER_C_RUN or none>"


def job(workflow, name):
    """Returns the text of the two-space-indented job `name` under `jobs:`."""
    body = workflow.split("\njobs:\n", 1)[1]
    parts = re.split(r"^  ([a-z][a-z0-9-]*):\n", body, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))[name]


def installs(job_text):
    """Returns the action reference and the `tool:` value of each taiki-e/install-action step, in order."""
    steps = re.split(r"^      - ", job_text, flags=re.MULTILINE)[1:]
    found = []
    for step in steps:
        action = re.search(r"^(?:        )?uses: (taiki-e/install-action@\S+)", step, flags=re.MULTILINE)
        if action:
            tool = re.search(r"^          tool: (.+)$", step, flags=re.MULTILINE).group(1)
            found.append((action.group(1), tool))
    return found


def runbook_phase(number):
    """The text of one `## <number>.` section of the release runbook."""
    return RUNBOOK.split(f"\n## {number}. ", 1)[1].split("\n## ", 1)[0]


class TierCReleaseInstalls(unittest.TestCase):
    def test_each_release_job_installs_the_tools_of_the_tag_build_with_the_same_action(self):
        for tier_c_name, ci_name in RELEASE_JOBS.items():
            with self.subTest(tier_c_name):
                tag_installs = installs(job(CI, ci_name))
                self.assertEqual(len(tag_installs), 1, ci_name)
                self.assertEqual(installs(job(TIER_C, tier_c_name)), tag_installs)


class CutReleaseRunbook(unittest.TestCase):
    # A failure names the missing text, not the whole phase.
    longMessage = False

    def test_the_check_runs_again_after_the_operator_confirms_and_before_the_tag(self):
        # An answer can come hours after the first check, and a newer run can fail in that time.
        tag_phase = runbook_phase(7)
        confirm = tag_phase.index("**Ask the operator** to confirm the tag")
        tag = tag_phase.index("git tag TAG MERGE_SHA")
        self.assertIn(CHECK, tag_phase[confirm:tag], "no Tier C check between the confirmation and the tag")

    def test_every_change_of_the_tag_candidate_saves_it_with_its_draft_base_and_run(self):
        # A resumed release reads this line, so the commit it tags, the range its changelog covers and the
        # run that cleared it change together.
        tag_phase = runbook_phase(7)
        self.assertIn(CANDIDATE_LINE, tag_phase, f"phase 7 does not define {CANDIDATE_LINE!r}")
        for change in ("Its squash commit becomes `MERGE_SHA`", "The fix commit becomes `MERGE_SHA`"):
            sentence_end = tag_phase.index(change) + len(change)
            self.assertIn("Tag candidate:", tag_phase[sentence_end : sentence_end + 400], change)
        self.assertIn("Tag candidate:", runbook_phase(2), "phase 2 does not resume from the Tag candidate line")

    def test_the_review_of_commits_ahead_of_the_changelog_includes_the_candidate(self):
        # When the candidate is a fix, its own commit ships in the release, so the range ends at it.
        self.assertIn("git log --first-parent DRAFT_BASE..MERGE_SHA`", runbook_phase(7), "the range does not end at MERGE_SHA")
        self.assertNotIn("DRAFT_BASE..MERGE_SHA^", RUNBOOK, "a range still ends before MERGE_SHA")


if __name__ == "__main__":
    unittest.main()

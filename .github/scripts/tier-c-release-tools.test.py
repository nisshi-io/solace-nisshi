"""Tests that Tier C's release jobs install the tools that a tag's release build installs.

On a `v*` tag, the `macos` and `windows` jobs of ci.yml install their tools with taiki-e/install-action, and
off a tag they skip that step. Tier C's `macos-release` and `windows-release` jobs are the only run of that
step before a tag, so a tool that only the tag installs fails first on the tag, and the tag costs its version.

Usage: python3 -I .github/scripts/tier-c-release-tools.test.py
"""

import pathlib
import re
import unittest

WORKFLOWS = pathlib.Path(__file__).resolve().parents[1] / "workflows"
CI = (WORKFLOWS / "ci.yml").read_text()
TIER_C = (WORKFLOWS / "tier-c.yml").read_text()

# Each Tier C release job, and the job of ci.yml that builds the same release on a tag.
RELEASE_JOBS = {"macos-release": "macos", "windows-release": "windows"}


def job(workflow, name):
    """Returns the text of the two-space-indented job `name` under `jobs:`."""
    body = workflow.split("\njobs:\n", 1)[1]
    parts = re.split(r"^  ([a-z][a-z0-9-]*):\n", body, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))[name]


def installed_tools(job_text):
    """Returns the `tool:` value of each taiki-e/install-action step of the job, in order."""
    steps = re.split(r"^      - ", job_text, flags=re.MULTILINE)[1:]
    return [
        re.search(r"^          tool: (.+)$", step, flags=re.MULTILINE).group(1)
        for step in steps
        if re.search(r"^(?:        )?uses: taiki-e/install-action@", step, flags=re.MULTILINE)
    ]


class TierCReleaseTools(unittest.TestCase):
    def test_each_release_job_installs_the_tools_of_the_tag_build(self):
        for tier_c_name, ci_name in RELEASE_JOBS.items():
            with self.subTest(tier_c_name):
                tag_tools = installed_tools(job(CI, ci_name))
                self.assertEqual(len(tag_tools), 1, ci_name)
                self.assertEqual(installed_tools(job(TIER_C, tier_c_name)), tag_tools)


if __name__ == "__main__":
    unittest.main()

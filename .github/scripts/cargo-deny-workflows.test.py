"""Tests of where cargo-deny blocks: which steps of dependencies.yml's `cargo-deny` job fail the job, and
which job stops a release on an advisory.

A pull request cannot run release.yml or cargo-deny-advisories.yml, and a pull request with no finding cannot
show that a finding only warns. These tests keep a change from making an advisory fail every pull request
again, from letting a release pass one, and from turning a ban, a license, a source or a stale lockfile into a
warning. cargo-deny-advisories.test.sh tests the script that both workflows call.

Usage: python3 -I .github/scripts/cargo-deny-workflows.test.py
"""

import pathlib
import re
import unittest

WORKFLOWS = pathlib.Path(__file__).resolve().parents[1] / "workflows"
DEPENDENCIES = (WORKFLOWS / "dependencies.yml").read_text()
RELEASE = (WORKFLOWS / "release.yml").read_text()
STRICT = (WORKFLOWS / "cargo-deny-advisories.yml").read_text()
LINT = (WORKFLOWS / "workflow-lint.yml").read_text()

NOT_CANCELLED = "if: ${{ !cancelled() }}"
ADVISORIES_SUCCESS = "needs.advisories.result == 'success'"


def jobs(workflow):
    """Returns each job's text, keyed by its name, from the two-space-indented keys under `jobs:`."""
    body = workflow.split("\njobs:\n", 1)[1]
    parts = re.split(r"^  ([a-z][a-z0-9-]*):\n", body, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))


def steps(job):
    """Returns each step's text, from the `- ` items under the job's `steps:`, without the comment lines."""
    body = job.split("\n    steps:\n", 1)[1]
    body = "\n".join(line for line in body.splitlines() if not line.lstrip().startswith("#"))
    return re.split(r"^      - ", body, flags=re.MULTILINE)[1:]


def run_command(step):
    found = re.search(r"^(?:        )?run: (.+)$", step, flags=re.MULTILINE)
    return found.group(1) if found else None


def uses(step):
    found = re.search(r"^(?:        )?uses: (.+)$", step, flags=re.MULTILINE)
    return found.group(1) if found else None


def needs(job):
    found = re.search(r"^    needs: \[([^\]]*)\]$", job, flags=re.MULTILINE)
    return {name.strip() for name in found.group(1).split(",")} if found else set()


def cargo_deny_steps(job):
    """Returns the steps that run cargo-deny, directly or through cargo-deny-advisories.sh, in order."""
    return [step for step in steps(job) if "cargo-deny" in (run_command(step) or "")]


def install_action(job):
    return [uses(step) for step in steps(job) if (uses(step) or "").startswith("taiki-e/install-action@")]


class DependenciesCargoDenyJob(unittest.TestCase):
    job = jobs(DEPENDENCIES)["cargo-deny"]

    def test_bans_licenses_sources_and_the_lockfile_fail_the_job(self):
        blocking = [step for step in cargo_deny_steps(self.job) if "continue-on-error: true" not in step]
        commands = [run_command(step) for step in blocking if run_command(step).startswith("cargo-deny ")]
        self.assertEqual(commands, ["cargo-deny --all-features --locked check bans licenses sources"])

    def test_a_failed_blocking_step_fails_the_job(self):
        header = self.job.split("\n    steps:\n", 1)[0]
        self.assertNotIn("continue-on-error", header)

    def test_the_advisories_steps_only_warn_for_both_lockfiles(self):
        commands = [run_command(step) for step in cargo_deny_steps(self.job)]
        self.assertIn(".github/scripts/cargo-deny-advisories.sh warn Cargo.toml --warn unmaintained", commands)
        self.assertIn(".github/scripts/cargo-deny-advisories.sh warn fuzz/Cargo.toml --warn unmaintained", commands)
        self.assertNotIn("strict", " ".join(commands))

    def test_no_cargo_deny_step_runs_every_check_at_once(self):
        # `check` with no check name runs the advisories check too, and that step would then fail
        # on an advisory again.
        for step in cargo_deny_steps(self.job):
            self.assertNotRegex(run_command(step), r"\bcheck( --warn unmaintained)?$")

    def test_each_step_after_the_first_runs_after_a_failed_step(self):
        # So that one run reports the findings of every check on both lockfiles.
        for step in cargo_deny_steps(self.job)[1:]:
            self.assertIn(NOT_CANCELLED, step)


class StrictAdvisoriesWorkflow(unittest.TestCase):
    by_name = jobs(STRICT)

    def test_only_another_workflow_runs_it(self):
        triggers = STRICT.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
        self.assertEqual(re.findall(r"^  ([a-z_]+):", triggers, flags=re.MULTILINE), ["workflow_call"])

    def test_one_job_runs_the_script_in_strict_mode_for_both_lockfiles(self):
        self.assertEqual(list(self.by_name), ["strict"])
        job_steps = cargo_deny_steps(self.by_name["strict"])
        self.assertEqual(
            [run_command(step) for step in job_steps],
            [
                ".github/scripts/cargo-deny-advisories.sh strict Cargo.toml --warn unmaintained",
                ".github/scripts/cargo-deny-advisories.sh strict fuzz/Cargo.toml --warn unmaintained",
            ],
        )
        self.assertIn(NOT_CANCELLED, job_steps[1])

    def test_a_finding_fails_the_job(self):
        self.assertNotIn("continue-on-error", self.by_name["strict"])

    def test_the_job_checks_out_the_commit_that_the_caller_names(self):
        # A release that is a dispatch checks a commit that is not the run's own.
        checkout = [step for step in steps(self.by_name["strict"]) if (uses(step) or "").startswith("actions/checkout@")]
        self.assertEqual(len(checkout), 1)
        self.assertIn("ref: ${{ inputs.ref }}", checkout[0])
        self.assertIn("persist-credentials: false", checkout[0])

    def test_the_workflow_only_reads_the_repository(self):
        self.assertIn("\npermissions:\n  contents: read\njobs:\n", STRICT)
        self.assertNotIn("permissions:", self.by_name["strict"])

    def test_the_release_checks_with_the_cargo_deny_of_the_pull_requests(self):
        release = install_action(self.by_name["strict"])
        self.assertEqual(len(release), 1)
        self.assertEqual(release, install_action(jobs(DEPENDENCIES)["cargo-deny"]))


class ReleaseWorkflow(unittest.TestCase):
    by_name = jobs(RELEASE)

    def test_the_advisories_job_calls_the_strict_workflow(self):
        self.assertRegex(self.by_name["advisories"], r"(?m)^    uses: \./\.github/workflows/cargo-deny-advisories\.yml$")

    def test_the_advisories_job_starts_at_once_and_the_build_the_scan_and_the_publish_wait_for_it(self):
        self.assertEqual(needs(self.by_name["advisories"]), set())
        for name in ("ci", "release-readiness", "override", "publish-image"):
            self.assertIn("advisories", needs(self.by_name[name]), name)

    def test_neither_the_override_nor_the_publish_runs_after_a_finding(self):
        # Both jobs run on `!cancelled()`, so a failed job in `needs` stops them only through
        # their `if`.
        for name in ("override", "publish-image"):
            self.assertIn(ADVISORIES_SUCCESS, self.by_name[name], name)

    def test_the_advisories_job_holds_no_permission_of_its_own(self):
        self.assertNotIn("permissions:", self.by_name["advisories"])


class WorkflowLint(unittest.TestCase):
    def test_every_pull_request_runs_both_tests(self):
        # A pull request rarely has a finding, and only a release runs strict mode, so these tests
        # are the only run of either failure path before a release depends on it.
        commands = [run_command(step) for step in steps(jobs(LINT)["actionlint"])]
        self.assertIn("bash .github/scripts/cargo-deny-advisories.test.sh", commands)
        self.assertIn("python3 -I .github/scripts/cargo-deny-workflows.test.py", commands)


if __name__ == "__main__":
    unittest.main()

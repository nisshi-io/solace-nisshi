"""Tests of where cargo-deny blocks: which steps of dependencies.yml's `cargo-deny` job fail the job, which
job stops a release on an advisory, and which scheduled job reports one before a release.

A pull request cannot run release.yml, tier-c.yml or cargo-deny-advisories.yml, and a pull request with no
finding cannot show that a finding only warns. These tests keep a change from making an advisory fail every
pull request again, from letting a release pass one, from hiding one until the release, and from turning a
ban, a license, a source or a stale lockfile into a warning. cargo-deny-advisories.test.sh tests the script
that the workflows call.

Usage: python3 -I .github/scripts/cargo-deny-workflows.test.py
"""

import pathlib
import re
import subprocess
import textwrap
import unittest

WORKFLOWS = pathlib.Path(__file__).resolve().parents[1] / "workflows"
DEPENDENCIES = (WORKFLOWS / "dependencies.yml").read_text()
RELEASE = (WORKFLOWS / "release.yml").read_text()
STRICT = (WORKFLOWS / "cargo-deny-advisories.yml").read_text()
LINT = (WORKFLOWS / "workflow-lint.yml").read_text()
TIER_C = (WORKFLOWS / "tier-c.yml").read_text()
RUNBOOK = (WORKFLOWS.parents[1] / ".claude" / "skills" / "cut-release" / "SKILL.md").read_text()

BLOCKING_COMMAND = "cargo-deny --all-features --locked check bans licenses sources"
NOT_CANCELLED = "if: ${{ !cancelled() }}"
# The only `if` that a cargo-deny step may have: it runs the step after a failed step. Any other
# condition can skip a check that must block, or skip a lockfile.
ALLOWED_STEP_CONDITIONS = ("", "${{ !cancelled() }}")
ADVISORIES_SUCCESS = "needs.advisories.result == 'success'"
STATUS_FUNCTION = re.compile(r"\b(always|cancelled|failure|success)\(")


def jobs(workflow):
    """Returns each job's text, keyed by its name, from the two-space-indented keys under `jobs:`."""
    body = workflow.split("\njobs:\n", 1)[1]
    parts = re.split(r"^  ([a-z][a-z0-9-]*):\n", body, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))


def job_keys(job):
    """Returns the job's own lines, before its steps."""
    return job.split("\n    steps:\n", 1)[0]


def steps(job):
    """Returns each step's text, from the `- ` items under the job's `steps:`, without the comment lines."""
    body = job.split("\n    steps:\n", 1)[1]
    body = "\n".join(line for line in body.splitlines() if not line.lstrip().startswith("#"))
    return re.split(r"^      - ", body, flags=re.MULTILINE)[1:]


def run_block(step):
    """Returns the step's `run:` value. A literal block keeps its lines, and a folded block becomes one line."""
    lines = step.splitlines()
    for index, line in enumerate(lines):
        found = re.match(r"^(?:        )?run: (.*)$", line)
        if not found:
            continue
        value = found.group(1)
        if value not in (">", ">-", "|", "|-"):
            return value
        block = []
        for following in lines[index + 1 :]:
            if following.strip() and not following.startswith("          "):
                break
            block.append(following)
        text = textwrap.dedent("\n".join(block)).strip("\n")
        return " ".join(text.split()) if value.startswith(">") else text
    return None


def uses(step):
    found = re.search(r"^(?:        )?uses: (.+)$", step, flags=re.MULTILINE)
    return found.group(1) if found else None


def needs(job):
    """Returns the jobs that `needs` names, in its inline list, block list or single-name form."""
    inline = re.search(r"^    needs: \[([^\]]*)\]$", job, flags=re.MULTILINE)
    if inline:
        return {name.strip() for name in inline.group(1).split(",")}
    single = re.search(r"^    needs: ([a-z][a-z0-9-]*)$", job, flags=re.MULTILINE)
    if single:
        return {single.group(1)}
    block = re.search(r"^    needs:\n((?:      - [a-z][a-z0-9-]*\n)+)", job, flags=re.MULTILINE)
    if block:
        return {line.strip()[2:] for line in block.group(1).splitlines()}
    return set()


def job_condition(job):
    """Returns the job's own `if:`, with a folded block joined into one line, or an empty string."""
    found = re.search(r"^    if: (.*)$((?:\n      .*)*)", job_keys(job), flags=re.MULTILINE)
    return " ".join((found.group(1) + found.group(2)).split()) if found else ""


def cargo_deny_steps(job):
    """Returns the steps that run cargo-deny, directly or through cargo-deny-advisories.sh, in order."""
    return [step for step in steps(job) if "cargo-deny" in (run_block(step) or "")]


def install_action(job):
    return [uses(step) for step in steps(job) if (uses(step) or "").startswith("taiki-e/install-action@")]


def step_condition(step):
    found = re.search(r"^(?:        )?if: (.*)$", step, flags=re.MULTILINE)
    return found.group(1) if found else ""


def continues_on_error(step):
    return re.search(r"^(?:        )?continue-on-error:", step, flags=re.MULTILINE) is not None


class DependenciesCargoDenyJob(unittest.TestCase):
    job = jobs(DEPENDENCIES)["cargo-deny"]

    def test_bans_licenses_sources_and_the_lockfile_fail_the_job(self):
        commands = [run_block(step) for step in cargo_deny_steps(self.job)]
        self.assertEqual([command for command in commands if command.startswith("cargo-deny ")], [BLOCKING_COMMAND])

    def test_no_cargo_deny_step_continues_on_error(self):
        self.assertNotIn("continue-on-error", job_keys(self.job))
        for step in cargo_deny_steps(self.job):
            self.assertFalse(continues_on_error(step), run_block(step))

    def test_the_advisories_steps_only_warn_for_both_lockfiles(self):
        commands = [run_block(step) for step in cargo_deny_steps(self.job)]
        self.assertIn(".github/scripts/cargo-deny-advisories.sh warn Cargo.toml --warn unmaintained", commands)
        self.assertIn(".github/scripts/cargo-deny-advisories.sh warn fuzz/Cargo.toml --warn unmaintained", commands)
        self.assertNotIn("strict", " ".join(commands))

    def test_no_cargo_deny_step_runs_every_check_at_once(self):
        # `check` with no check name runs the advisories check too, and that step would then fail
        # on an advisory again.
        for step in cargo_deny_steps(self.job):
            self.assertNotRegex(run_block(step), r"\bcheck( --warn unmaintained)?$")

    def test_each_step_after_the_first_runs_after_a_failed_step(self):
        # So that one run reports the findings of every check on both lockfiles.
        for step in cargo_deny_steps(self.job)[1:]:
            self.assertIn(NOT_CANCELLED, step)

    def test_no_cargo_deny_step_skips_on_another_condition(self):
        for step in cargo_deny_steps(self.job):
            self.assertIn(step_condition(step), ALLOWED_STEP_CONDITIONS, run_block(step))


class StrictAdvisoriesWorkflow(unittest.TestCase):
    by_name = jobs(STRICT)

    def test_only_another_workflow_runs_it_and_it_names_the_commit(self):
        triggers = STRICT.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
        self.assertEqual(re.findall(r"^  ([a-z_]+):", triggers, flags=re.MULTILINE), ["workflow_call"])
        self.assertRegex(triggers, r"\n      ref:\n(?:        #.*\n)*        required: true\n")

    def test_one_job_runs_the_script_in_strict_mode_for_both_lockfiles(self):
        self.assertEqual(list(self.by_name), ["strict"])
        job_steps = cargo_deny_steps(self.by_name["strict"])
        self.assertEqual(
            [run_block(step) for step in job_steps],
            [
                ".github/scripts/cargo-deny-advisories.sh strict Cargo.toml --warn unmaintained",
                ".github/scripts/cargo-deny-advisories.sh strict fuzz/Cargo.toml --warn unmaintained",
            ],
        )
        self.assertIn(NOT_CANCELLED, job_steps[1])

    def test_a_finding_fails_the_job(self):
        self.assertNotIn("continue-on-error", self.by_name["strict"])

    def test_no_step_and_not_the_job_skips_on_a_condition(self):
        strict = self.by_name["strict"]
        self.assertEqual(job_condition(strict), "")
        for step in steps(strict):
            self.assertIn(step_condition(step), ALLOWED_STEP_CONDITIONS, run_block(step) or uses(step))

    def test_the_job_refuses_a_ref_that_can_move_before_it_checks_out(self):
        job_steps = steps(self.by_name["strict"])
        self.assertTrue((uses(job_steps[1]) or "").startswith("actions/checkout@"))
        check = run_block(job_steps[0])
        for ref, want in [
            ("0123456789abcdef0123456789abcdef01234567", 0),
            ("refs/tags/v1.2.3", 0),
            ("main", 1),
            ("refs/heads/main", 1),
            ("0123456", 1),
            ("", 1),
        ]:
            result = subprocess.run(["bash", "-c", check], env={"REF": ref}, capture_output=True, text=True)
            self.assertEqual(result.returncode, want, ref)

    def test_the_job_checks_out_the_commit_that_the_caller_names(self):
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

    def test_the_advisories_job_calls_the_strict_workflow_on_the_tagged_commit(self):
        advisories = self.by_name["advisories"]
        self.assertRegex(advisories, r"(?m)^    uses: \./\.github/workflows/cargo-deny-advisories\.yml$")
        self.assertIn("\n    with:\n      ref: ${{ github.sha }}\n", advisories)

    def test_the_advisories_job_starts_at_once_and_the_build_the_scan_and_the_publish_wait_for_it(self):
        self.assertEqual(needs(self.by_name["advisories"]), set())
        for name in ("ci", "release-readiness", "override", "publish-image"):
            self.assertIn("advisories", needs(self.by_name[name]), name)

    def test_no_job_that_waits_for_advisories_runs_after_it_fails(self):
        # A status function in a job's `if` replaces the rule that every job in `needs` passed. The
        # override and the publish use one, so their `if` must check advisories itself.
        for name in ("ci", "release-readiness"):
            self.assertNotRegex(job_condition(self.by_name[name]), STATUS_FUNCTION, name)
        for name in ("override", "publish-image"):
            self.assertIn(ADVISORIES_SUCCESS, job_condition(self.by_name[name]), name)

    def test_the_advisories_job_holds_no_permission_of_its_own_and_always_runs(self):
        self.assertNotIn("permissions:", self.by_name["advisories"])
        self.assertEqual(job_condition(self.by_name["advisories"]), "")


class TierCWorkflow(unittest.TestCase):
    # A pull request only warns on an advisory, so without this job a new one shows first when a release
    # fails on it. Tier C runs the release's check on main twice a day, and its alert opens an issue.
    by_name = jobs(TIER_C)

    def test_the_workflow_runs_on_a_schedule(self):
        triggers = TIER_C.split("\non:\n", 1)[1].split("\nconcurrency:", 1)[0]
        self.assertRegex(triggers, r"(?m)^  schedule:\n(?:    #.*\n)*    - cron: ")

    def test_the_advisories_job_calls_the_strict_workflow_on_the_tip_of_main(self):
        advisories = self.by_name["advisories"]
        self.assertRegex(advisories, r"(?m)^    uses: \./\.github/workflows/cargo-deny-advisories\.yml$")
        self.assertIn("\n    with:\n      ref: ${{ github.sha }}\n", advisories)
        self.assertEqual(job_condition(advisories), "github.ref == 'refs/heads/main'")
        self.assertNotIn("permissions:", advisories)

    def test_a_finding_opens_or_updates_the_nightly_failure_issue(self):
        alert = self.by_name["alert"]
        self.assertIn("advisories", needs(alert))
        self.assertIn("!cancelled()", job_condition(alert))

    def test_the_edge_image_does_not_wait_for_the_advisories_job(self):
        for name in ("edge-gate", "edge-publish"):
            self.assertNotIn("advisories", needs(self.by_name[name]), name)


def runbook_phase(number):
    """The text of one `## <number>.` section of the release runbook."""
    return RUNBOOK.split(f"\n## {number}. ", 1)[1].split("\n## ", 1)[0]


class CutReleaseRunbook(unittest.TestCase):
    # release.yml's advisories job fails after the tag exists, and a tag is never moved, so a finding
    # there costs the version. The runbook runs the same commands before the tag, and says what to do
    # when the job fails.

    def test_the_runbook_runs_the_commands_of_the_release_check(self):
        commands = [run_block(step) for step in cargo_deny_steps(jobs(STRICT)["strict"])]
        fenced = re.findall(r"```bash\n(.*?)```", RUNBOOK, flags=re.DOTALL)
        lines = {line.strip() for block in fenced for line in block.splitlines()}
        for command in commands:
            self.assertIn(command, lines)

    def test_the_tag_check_the_watch_and_the_report_name_the_advisories_job(self):
        for number in (7, 8, 9):
            self.assertIn("`advisories`", runbook_phase(number), f"phase {number}")


class WorkflowLint(unittest.TestCase):
    def test_every_pull_request_runs_both_tests(self):
        # A pull request rarely has a finding, and only a release runs strict mode, so these tests
        # are the only run of either failure path before a release depends on it.
        commands = [run_block(step) for step in steps(jobs(LINT)["actionlint"])]
        self.assertIn("bash .github/scripts/cargo-deny-advisories.test.sh", commands)
        self.assertIn("python3 -I .github/scripts/cargo-deny-workflows.test.py", commands)


if __name__ == "__main__":
    unittest.main()

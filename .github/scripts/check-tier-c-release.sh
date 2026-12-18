#!/usr/bin/env bash
#
# Passes when Tier C shows that today's runners still build a release of
# MERGE_SHA: the newest run of tier-c.yml on main that ran both
# `windows-release` and `macos-release` passed both and started less than 12
# hours ago, and so did the newest such run of a commit that the tag includes.
# /cut-release runs it before it tags, from a checkout that has MERGE_SHA.
#
# On a `v*` tag, the `windows` and `macos` jobs of ci.yml install their tools
# and build the release, and off a tag they only run `cargo check`. Those two
# Tier C jobs are the only run of the tag's steps before a tag, so a runner
# image that breaks a step fails there first. A tag that fails on such a step
# costs its version, because a tag is never moved.
#
# The check reads the newest run, not the newest green one, so a failure in a
# later run stops the tag even when an earlier run passed. A pass of a commit
# that the tag doesn't include can't clear a failure of one that it does,
# because the fix may be in the later commit only, so the newest run of
# MERGE_SHA or of a commit before it must pass too, and the check fails when
# it finds no such run. The check passes over a
# run in which either job was skipped or cancelled. Tier C runs twice a day,
# so a run older than 12 hours missed the latest scheduled run, and a
# `gh workflow run tier-c.yml --ref main` gives a new one.
#
# With RUN_ID, the check also requires that run to be a finished tier-c run
# of MERGE_SHA on main that passed both jobs: the run that /cut-release
# started, or the one that it saved, for the commit that it tags.
#
# Exit status: 0 the check passed; 1 do not tag; 2 a usage error, or gh failed;
# 3 a run is still queued or running, so wait for it and run the check again.
#
# Usage: check-tier-c-release.sh MERGE_SHA [RUN_ID]
# Test:  .github/scripts/check-tier-c-release.test.sh
#
set -euo pipefail

FRESH_SECONDS=$((12 * 3600))
# The most runs that the check lists, newest first. It reads them until it
# finds a decisive run of a commit that the tag includes, so it must reach
# past every run of a later commit. At two runs a day, 1000 runs go back more
# than a year.
RUN_LIMIT=1000
RELEASE_JOBS='["windows-release", "macos-release"]'

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
  echo "Usage: check-tier-c-release.sh MERGE_SHA [RUN_ID]" >&2
  exit 2
fi
merge_sha="$1"
given_run="${2:-}"
if ! [[ "$merge_sha" =~ ^[0-9a-f]{40}$ ]]; then
  echo "::error::MERGE_SHA must be a full commit SHA, not '${merge_sha}'." >&2
  exit 2
fi
if [ -n "$given_run" ] && ! [[ "$given_run" =~ ^[0-9]+$ ]]; then
  echo "::error::RUN_ID must be a run's numeric ID, not '${given_run}'." >&2
  exit 2
fi
if ! git cat-file -e "${merge_sha}^{commit}" 2>/dev/null; then
  echo "::error::${merge_sha} is not in this checkout. Run 'git fetch origin main' first." >&2
  exit 2
fi
# The tests set NOW, so that the age of their runs stays fixed.
now="${NOW:-$(date -u +%s)}"

view_run() {
  gh run view "$1" --repo nisshi-io/solace-nisshi \
    --json databaseId,workflowName,event,headBranch,headSha,status,createdAt,jobs 2>/dev/null || {
    echo "::error::The check could not read run $1 with gh." >&2
    exit 2
  }
}

# Prints the run's verdict on the two jobs: pass, fail <job> <conclusion>, or
# undecided when either job was skipped, cancelled or never ran.
verdict() {
  jq -r --argjson names "$RELEASE_JOBS" '
    [.jobs[] | select(.name as $n | $names | index($n)) | {name, conclusion}] as $jobs
    | ($jobs | map(select(.conclusion == "failure" or .conclusion == "timed_out")) | first) as $failed
    | if $failed then "fail \($failed.name) \($failed.conclusion)"
      elif ($jobs | length) == 2 and ($jobs | all(.conclusion == "success")) then "pass"
      else "undecided" end'
}

if [ -n "$given_run" ]; then
  given=$(view_run "$given_run")
  if ! jq -e --arg sha "$merge_sha" '
      .workflowName == "tier-c" and .headBranch == "main" and .headSha == $sha
      and (.event == "workflow_dispatch" or .event == "schedule")' <<<"$given" >/dev/null; then
    echo "::error::Run ${given_run} is not a tier-c run of ${merge_sha} on main: $(jq -c '{workflowName, event, headBranch, headSha}' <<<"$given")"
    exit 1
  fi
  status=$(jq -r .status <<<"$given")
  if [ "$status" != completed ]; then
    echo "Run ${given_run} is ${status}. Wait for it with 'gh run watch ${given_run} --exit-status', then run the check again."
    exit 3
  fi
  given_verdict=$(verdict <<<"$given")
  if [ "$given_verdict" != pass ]; then
    echo "::error::Run ${given_run} did not pass both release jobs: ${given_verdict}. Do not tag."
    exit 1
  fi
fi

runs=$(gh run list --repo nisshi-io/solace-nisshi --workflow tier-c.yml --branch main --limit "$RUN_LIMIT" \
  --json databaseId,event,headSha,status,createdAt 2>/dev/null) || {
  echo "::error::The check could not list the tier-c runs with gh." >&2
  exit 2
}
# A manual run from another branch carries main's name only if it ran on
# main, and every Tier C job skips on another ref, so only these two events
# count.
runs=$(jq '[.[] | select(.event == "schedule" or .event == "workflow_dispatch")]' <<<"$runs")

unfinished=$(jq -r 'map(select(.status != "completed")) | first | select(.) | "\(.databaseId) \(.status)"' <<<"$runs")
if [ -n "$unfinished" ]; then
  read -r id status <<<"$unfinished"
  echo "Run ${id} is ${status}. Wait for it with 'gh run watch ${id} --exit-status', then run the check again."
  exit 3
fi

newest=
newest_included=
for id in $(jq -r '.[].databaseId' <<<"$runs"); do
  run=$(view_run "$id")
  [ "$(verdict <<<"$run")" = undecided ] && continue
  [ -n "$newest" ] || newest="$run"
  if git merge-base --is-ancestor "$(jq -r .headSha <<<"$run")" "$merge_sha" 2>/dev/null; then
    newest_included="$run"
    break
  fi
done

if [ -z "$newest" ]; then
  echo "::error::There is no tier-c run on main in the last ${RUN_LIMIT} that ran both release jobs. Start one with 'gh workflow run tier-c.yml --ref main', and check that run."
  exit 1
fi

id=$(jq -r .databaseId <<<"$newest")
run_verdict=$(verdict <<<"$newest")
if [ "$run_verdict" != pass ]; then
  read -r _ job conclusion <<<"$run_verdict"
  echo "::error::${job} ended in ${conclusion} in run ${id}, the newest tier-c run on main that ran both release jobs. Do not tag: the same step would fail on the tag."
  exit 1
fi
created=$(jq -r .createdAt <<<"$newest")
age=$((now - $(jq -n --arg t "$created" '$t | fromdateiso8601')))
if [ "$age" -gt "$FRESH_SECONDS" ]; then
  echo "::error::Run ${id}, the newest tier-c run on main that ran both release jobs, started at ${created}, more than 12 hours ago. Start one with 'gh workflow run tier-c.yml --ref main', and check that run."
  exit 1
fi

if [ -z "$newest_included" ]; then
  echo "::error::There is no tier-c run of ${merge_sha} or of a commit before it, in the last ${RUN_LIMIT} runs on main, that ran both release jobs. A pass of a later commit doesn't show that the tag builds. Start a run on ${merge_sha} with 'gh workflow run tier-c.yml --ref main' while main is at it, and check that run."
  exit 1
fi
included_verdict=$(verdict <<<"$newest_included")
if [ "$included_verdict" != pass ]; then
  read -r _ job conclusion <<<"$included_verdict"
  echo "::error::Run $(jq -r .databaseId <<<"$newest_included") tested $(jq -r .headSha <<<"$newest_included"), which the tag includes, and ${job} ended in ${conclusion}. A pass of a later commit doesn't clear it: only a passing run of ${merge_sha} or of a commit before it does. Do not tag."
  exit 1
fi

echo "Run ${id} passed windows-release and macos-release at $(jq -r .headSha <<<"$newest"), started at ${created}."

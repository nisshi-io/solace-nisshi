#!/usr/bin/env bash
#
# Self-test for check-tier-c-release.sh. The regressions that matter are a
# check that passes when it should stop the tag: a green run from another
# branch or another commit taken as the dispatched run, a green run older
# than a newer failure, or a green run too old to show that today's runner
# images still build the release. Any of these lets a tag fail on a release
# build step, and the tag costs its version.
#
# A fake `gh` on PATH answers from JSON files in a directory, so the cases
# need no network. A small git repository gives the runs real commits, so the
# check can tell which of them the tag includes.
#
# Run manually:  .github/scripts/check-tier-c-release.test.sh
# Runs in CI in workflow-lint.yml's actionlint job.
#
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CHECK="${SCRIPT_DIR}/check-tier-c-release.sh"

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

# The fake answers `gh run list ...` with list.json, cut to `--limit` runs as
# gh cuts it, and `gh run view <id> ...` with run-<id>.json, from
# $FAKE_GH_DIR. A missing file is an error, as gh gives for an unknown run.
mkdir -p "$WORK/bin"
cat > "$WORK/bin/gh" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
case "$1 $2" in
  "run list")
    limit=20
    while [ "$#" -gt 0 ]; do
      if [ "$1" = --limit ]; then limit="$2"; fi
      shift
    done
    jq --argjson limit "$limit" '.[:$limit]' "$FAKE_GH_DIR/list.json"
    ;;
  "run view") cat "$FAKE_GH_DIR/run-$3.json" ;;
  *) echo "fake gh: unexpected arguments: $*" >&2; exit 1 ;;
esac
SH
chmod +x "$WORK/bin/gh"

# Three commits on one line: the tag includes PARENT_SHA and MERGE_SHA, and
# not OTHER_SHA, which landed on main after MERGE_SHA.
REPO="$WORK/repo"
git init -q "$REPO"
commit() {
  git -C "$REPO" -c user.name=test -c user.email=test@example.invalid \
    commit -q --allow-empty -m "$1"
  git -C "$REPO" rev-parse HEAD
}
PARENT_SHA=$(commit parent)
MERGE_SHA=$(commit release)
OTHER_SHA=$(commit later)
# 2026-12-17T12:00:00Z. Each case's runs are dated relative to it.
NOW=1797508800

iso() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ; }

# add_run <dir> <id> <event> <branch> <sha> <status> <hours ago> <windows> <macos>
# writes run-<id>.json, as `gh run view --json` prints it, and adds the run to
# the dir's run list, newest first in the order of the calls.
add_run() {
  local dir="$1" id="$2" event="$3" branch="$4" sha="$5" status="$6" ago="$7" win="$8" mac="$9"
  local created
  created=$(iso $((NOW - ago * 3600)))
  jq -n --argjson id "$id" --arg event "$event" --arg branch "$branch" --arg sha "$sha" \
    --arg status "$status" --arg created "$created" --arg win "$win" --arg mac "$mac" '{
      databaseId: $id, workflowName: "tier-c", event: $event, headBranch: $branch, headSha: $sha,
      status: $status, createdAt: $created,
      jobs: [
        {name: "test", conclusion: "failure"},
        {name: "windows-release", conclusion: $win},
        {name: "macos-release", conclusion: $mac}
      ]}' > "$dir/run-$id.json"
  [ -f "$dir/list.json" ] || echo '[]' > "$dir/list.json"
  if [ "$branch" = main ]; then
    jq --slurpfile r "$dir/run-$id.json" '. + [$r[0] | del(.jobs, .workflowName, .headBranch)]' \
      "$dir/list.json" > "$dir/list.tmp" && mv "$dir/list.tmp" "$dir/list.json"
  fi
}

pass_count=0
fail_count=0

# expect <case> <want exit status> <pattern> <dir> [run id] - run the check
# against the fake gh in <dir>; assert its exit status and that its output
# matches <pattern>, so a case that fails for another reason fails here.
expect() {
  local case="$1" want="$2" pattern="$3" dir="$4" got=0
  shift 4
  (cd "$REPO" && PATH="$WORK/bin:$PATH" FAKE_GH_DIR="$dir" NOW="$NOW" \
    "$BASH" "$CHECK" "$MERGE_SHA" "$@") > "$WORK/out.log" 2>&1 || got=$?
  local result="$got"
  if ! grep -q -i -e "$pattern" "$WORK/out.log"; then result="$got without [$pattern]"; fi
  if [ "$result" = "$want" ]; then
    pass_count=$((pass_count + 1)); printf 'ok   - %s: exit %s\n' "$case" "$want"
  else
    fail_count=$((fail_count + 1)); printf 'FAIL - %s: want [%s] got [%s]\n' "$case" "$want" "$result"
    sed 's/^/       /' "$WORK/out.log"
  fi
}

new_case() { mkdir -p "$WORK/$1"; echo "$WORK/$1"; }

case_dir=$(new_case scheduled-green)
add_run "$case_dir" 30 schedule main "$OTHER_SHA" completed 3 success success
add_run "$case_dir" 20 schedule main "$OTHER_SHA" completed 15 failure success
add_run "$case_dir" 10 schedule main "$MERGE_SHA" completed 20 success success
expect "the newest scheduled run passed both jobs" 0 'run 30 passed' "$case_dir"

case_dir=$(new_case scheduled-red)
add_run "$case_dir" 30 schedule main "$MERGE_SHA" completed 3 failure success
add_run "$case_dir" 20 schedule main "$OTHER_SHA" completed 15 success success
expect "the newest run failed windows-release" 1 'windows-release.*failure.*run 30' "$case_dir"

case_dir=$(new_case newer-failure)
add_run "$case_dir" 40 schedule main "$OTHER_SHA" completed 1 success failure
add_run "$case_dir" 30 workflow_dispatch main "$MERGE_SHA" completed 4 success success
expect "a newer run failed after the dispatched run passed" 1 'macos-release.*failure.*run 40' "$case_dir" 30

case_dir=$(new_case stale)
add_run "$case_dir" 30 schedule main "$MERGE_SHA" completed 13 success success
expect "the newest decisive run is older than 12 hours" 1 'more than 12 hours' "$case_dir"

case_dir=$(new_case skipped-jobs)
add_run "$case_dir" 40 workflow_dispatch main "$OTHER_SHA" completed 1 skipped cancelled
add_run "$case_dir" 30 schedule main "$MERGE_SHA" completed 2 success success
expect "a run whose release jobs did not run is passed over" 0 'run 30 passed' "$case_dir"

case_dir=$(new_case none-decisive)
add_run "$case_dir" 30 schedule main "$OTHER_SHA" completed 2 cancelled cancelled
expect "no run of main ran both jobs" 1 'no tier-c run on main' "$case_dir"

case_dir=$(new_case in-progress)
add_run "$case_dir" 40 schedule main "$OTHER_SHA" in_progress 0 "" ""
add_run "$case_dir" 30 schedule main "$OTHER_SHA" completed 3 success success
expect "a run on main is still running" 3 'run 40 is in_progress' "$case_dir"

case_dir=$(new_case dispatched-green)
add_run "$case_dir" 50 schedule main "$OTHER_SHA" completed 11 failure success
add_run "$case_dir" 60 workflow_dispatch main "$MERGE_SHA" completed 1 success success
# The list holds the newest run first, so the dispatched run goes first.
jq 'reverse' "$case_dir/list.json" > "$case_dir/list.tmp" && mv "$case_dir/list.tmp" "$case_dir/list.json"
expect "the dispatched run of MERGE_SHA on main passed" 0 'run 60 passed' "$case_dir" 60

case_dir=$(new_case dispatched-other-branch)
add_run "$case_dir" 30 schedule main "$OTHER_SHA" completed 2 success success
add_run "$case_dir" 60 workflow_dispatch fm/some-branch "$MERGE_SHA" completed 1 success success
expect "the given run is on another branch" 1 'run 60 is not a tier-c run of' "$case_dir" 60

case_dir=$(new_case dispatched-other-commit)
add_run "$case_dir" 60 workflow_dispatch main "$OTHER_SHA" completed 1 success success
expect "the given run tested another commit" 1 'run 60 is not a tier-c run of' "$case_dir" 60

case_dir=$(new_case dispatched-running)
add_run "$case_dir" 60 workflow_dispatch main "$MERGE_SHA" queued 0 "" ""
expect "the given run has not finished" 3 'run 60 is queued' "$case_dir" 60

case_dir=$(new_case dispatched-unknown)
add_run "$case_dir" 30 schedule main "$OTHER_SHA" completed 2 success success
expect "the given run does not exist" 2 'could not read run 99' "$case_dir" 99

case_dir=$(new_case failure-on-merge-sha-then-later-pass)
add_run "$case_dir" 40 schedule main "$OTHER_SHA" completed 1 success success
add_run "$case_dir" 30 schedule main "$MERGE_SHA" completed 3 failure success
expect "a pass on a later commit leaves a failure of MERGE_SHA in place" 1 'run 30 tested .* which the tag includes' "$case_dir"

case_dir=$(new_case failure-on-parent-then-later-pass)
add_run "$case_dir" 40 schedule main "$OTHER_SHA" completed 1 success success
add_run "$case_dir" 30 schedule main "$PARENT_SHA" completed 3 success failure
expect "a pass on a later commit leaves a failure of an earlier commit in place" 1 'run 30 tested .* which the tag includes' "$case_dir"

case_dir=$(new_case failure-on-parent-then-pass-on-merge-sha)
add_run "$case_dir" 40 workflow_dispatch main "$MERGE_SHA" completed 1 success success
add_run "$case_dir" 30 schedule main "$PARENT_SHA" completed 3 failure success
expect "a pass of MERGE_SHA clears a failure of an earlier commit" 0 'run 40 passed' "$case_dir" 40

case_dir=$(new_case failure-on-merge-sha-then-20-later-passes)
for id in $(seq 60 -1 41); do
  add_run "$case_dir" "$id" schedule main "$OTHER_SHA" completed 1 success success
done
add_run "$case_dir" 30 schedule main "$MERGE_SHA" completed 3 failure success
expect "a failure of MERGE_SHA stays in place behind 20 later passes" 1 'run 30 tested .* which the tag includes' "$case_dir"

case_dir=$(new_case no-run-of-an-included-commit)
add_run "$case_dir" 40 schedule main "$OTHER_SHA" completed 1 success success
expect "a pass of later commits alone does not clear the tag" 1 'no tier-c run of' "$case_dir"

case_dir=$(new_case given-run-failed-later-pass-elsewhere)
add_run "$case_dir" 70 schedule main "$OTHER_SHA" completed 1 success success
add_run "$case_dir" 60 workflow_dispatch main "$MERGE_SHA" completed 2 failure success
expect "a failed given run is refused when a later commit passed" 1 'run 60 did not pass' "$case_dir" 60

case_dir=$(new_case given-run-failed-later-pass-on-merge-sha)
add_run "$case_dir" 70 schedule main "$MERGE_SHA" completed 1 success success
add_run "$case_dir" 60 workflow_dispatch main "$MERGE_SHA" completed 2 failure success
expect "a failed given run is refused when a later run of MERGE_SHA passed" 1 'run 60 did not pass' "$case_dir" 60

case_dir=$(new_case unknown-merge-sha)
add_run "$case_dir" 30 schedule main "$OTHER_SHA" completed 2 success success
saved_merge_sha="$MERGE_SHA"
MERGE_SHA=3333333333333333333333333333333333333333
expect "a MERGE_SHA missing from the checkout is refused" 2 'not in this checkout' "$case_dir"
MERGE_SHA="$saved_merge_sha"

(cd "$REPO" && PATH="$WORK/bin:$PATH" FAKE_GH_DIR="$WORK/scheduled-green" NOW="$NOW" \
  "$BASH" "$CHECK" 1111111) > "$WORK/out.log" 2>&1 && got=0 || got=$?
if [ "$got" = 2 ] && grep -q 'full commit SHA' "$WORK/out.log"; then
  pass_count=$((pass_count + 1)); echo "ok   - a short commit is refused: exit 2"
else
  fail_count=$((fail_count + 1)); echo "FAIL - a short commit is refused: got exit $got"; sed 's/^/       /' "$WORK/out.log"
fi

printf '\n%d passed, %d failed\n' "$pass_count" "$fail_count"
[ "$fail_count" -eq 0 ]

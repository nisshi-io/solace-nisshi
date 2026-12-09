#!/usr/bin/env bash
#
# Self-test for cargo-deny-advisories.sh, with a fake cargo-deny. The
# regressions that matter: a finding that fails a pull request, which blocks
# every open pull request on an upstream event, and a finding that passes a
# release, which ships a crate with a known advisory or a yanked version.
#
# Run manually:  .github/scripts/cargo-deny-advisories.test.sh
# Runs in CI in workflow-lint.yml's actionlint job.
#
# shellcheck disable=SC2016 # the backticks are Markdown and cargo-deny text, not commands
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CHECK="${SCRIPT_DIR}/cargo-deny-advisories.sh"

WORK=$(mktemp -d)
# The fake cargo-deny reads WORK.
export WORK
trap 'rm -rf "$WORK"' EXIT
mkdir "$WORK/bin"

# The fake prints FAKE_OUTPUT, records its arguments one per line in
# $WORK/args, and exits with FAKE_STATUS.
cat > "$WORK/bin/cargo-deny" <<'EOF'
#!/usr/bin/env bash
set -eu
printf '%s\n' "$@" > "$WORK/args"
printf '%s' "${FAKE_OUTPUT:-}" >&2
exit "${FAKE_STATUS:-0}"
EOF
chmod +x "$WORK/bin/cargo-deny"

YANKED='error[yanked]: detected yanked crate (try `cargo update -p serde`)
   ┌─ Cargo.lock:1:1
'
VULNERABILITY='error[vulnerability]: Parsing Value from untrusted input can overflow stack
   ┌─ Cargo.lock:2:1
   │
 2 │ serde_json 1.0.140 registry+https://github.com/rust-lang/crates.io-index
   │ ━━━━━━━━━━━━━━━━━━ security vulnerability detected
   │
   ├ ID: RUSTSEC-2026-0659
   ├ Advisory: https://rustsec.org/advisories/RUSTSEC-2026-0659
'
NO_DATABASE='2026-12-09 20:40:13 [ERROR] failed to fetch advisory database https://github.com/RustSec/advisory-db
fatal: unable to access the advisory database
'

pass_count=0
fail_count=0

# run <mode> <manifest> [<arg>...] runs the script with the fake on PATH, and
# leaves its exit status in $status, its output in $WORK/out and the job
# summary in $WORK/summary.
run() {
  : > "$WORK/summary"
  rm -f "$WORK/args"
  if PATH="$WORK/bin:$PATH" GITHUB_STEP_SUMMARY="$WORK/summary" \
    bash "$CHECK" "$@" > "$WORK/out" 2>&1; then
    status=0
  else
    status=$?
  fi
}

# check <case> <command>... records one assertion: the command must succeed.
check() {
  local name="$1"
  shift
  if "$@"; then
    pass_count=$((pass_count + 1))
    printf 'ok   - %s\n' "$name"
  else
    fail_count=$((fail_count + 1))
    printf 'FAIL - %s: [%s] failed\n' "$name" "$*"
    sed 's/^/       out: /' "$WORK/out"
    sed 's/^/       summary: /' "$WORK/summary"
  fi
}

# not <command>... succeeds when the command fails.
not() {
  if "$@"; then
    return 1
  fi
}

FAKE_STATUS=0 FAKE_OUTPUT='advisories ok
' run warn Cargo.toml
check "warn, clean: exits 0" [ "$status" -eq 0 ]
check "warn, clean: no annotation" not grep -q "^::" "$WORK/out"
check "warn, clean: the summary names the lockfile" grep -qF '`Cargo.toml`: cargo-deny reported no finding.' "$WORK/summary"
check "warn, clean: the log keeps cargo-deny's output" grep -qF "advisories ok" "$WORK/out"

FAKE_STATUS=1 FAKE_OUTPUT=$YANKED run warn fuzz/Cargo.toml
check "warn, yanked: exits 0" [ "$status" -eq 0 ]
check "warn, yanked: a warning annotation names the lockfile" grep -qF "::warning title=cargo-deny advisories::fuzz/Cargo.toml: cargo-deny exited 1." "$WORK/out"
check "warn, yanked: no error annotation" not grep -q "^::error" "$WORK/out"
check "warn, yanked: the summary lists the finding" grep -qF "error[yanked]: detected yanked crate" "$WORK/summary"
check "warn, yanked: the summary says a release stops on it" grep -qF "a release runs the same check and stops on it" "$WORK/summary"

# cargo-deny prints each crate's inclusion graph after the finding, so the
# finding is often far above the last line of the output.
INCLUSION_GRAPH=$(for crate in $(seq 1 30); do printf '   ├── crate-%s v1.0.0\n' "$crate"; done)
FAKE_STATUS=1 FAKE_OUTPUT="${YANKED}${INCLUSION_GRAPH}
" run warn Cargo.toml
check "warn, finding above a long graph: the summary lists the finding" grep -qF "error[yanked]: detected yanked crate" "$WORK/summary"
check "warn, finding above a long graph: the summary leaves out the graph" not grep -qF "crate-30 v1.0.0" "$WORK/summary"

FAKE_STATUS=1 FAKE_OUTPUT=$YANKED run strict Cargo.toml
check "strict, yanked: exits 1" [ "$status" -eq 1 ]
check "strict, yanked: an error annotation names the lockfile" grep -qF "::error title=cargo-deny advisories::Cargo.toml: cargo-deny exited 1." "$WORK/out"
check "strict, yanked: the summary lists the finding" grep -qF "error[yanked]: detected yanked crate" "$WORK/summary"
check "strict, yanked: the summary says the run fails" grep -qF "so this run fails" "$WORK/summary"

# `ignore` in deny.toml takes the advisory ID, which cargo-deny prints below the
# finding's first line.
FAKE_STATUS=1 FAKE_OUTPUT=$VULNERABILITY run warn Cargo.toml
check "warn, vulnerability: the summary lists the finding" grep -qF "error[vulnerability]: Parsing Value" "$WORK/summary"
check "warn, vulnerability: the summary gives the advisory ID" grep -qF "ID: RUSTSEC-2026-0659" "$WORK/summary"
check "warn, vulnerability: the summary leaves out the lockfile lines" not grep -qF "serde_json 1.0.140" "$WORK/summary"

FAKE_STATUS=0 FAKE_OUTPUT='advisories ok
' run strict Cargo.toml
check "strict, clean: exits 0" [ "$status" -eq 0 ]
check "strict, clean: no annotation" not grep -q "^::" "$WORK/out"

# A failed fetch of the database prints no finding, so the summary shows the
# last lines of the output instead.
FAKE_STATUS=1 FAKE_OUTPUT=$NO_DATABASE run warn Cargo.toml
check "warn, no database: exits 0" [ "$status" -eq 0 ]
check "warn, no database: the summary shows why" grep -qF "failed to fetch advisory database" "$WORK/summary"
FAKE_STATUS=1 FAKE_OUTPUT=$NO_DATABASE run strict Cargo.toml
check "strict, no database: exits 1" [ "$status" -eq 1 ]

# Any non-zero exit is a finding to the script, also an exit that is not 1.
FAKE_STATUS=101 FAKE_OUTPUT='thread main panicked
' run warn Cargo.toml
check "warn, cargo-deny panics: exits 0" [ "$status" -eq 0 ]
check "warn, cargo-deny panics: the annotation gives the exit status" grep -qF "cargo-deny exited 101." "$WORK/out"
FAKE_STATUS=101 FAKE_OUTPUT='thread main panicked
' run strict Cargo.toml
check "strict, cargo-deny panics: exits 1" [ "$status" -eq 1 ]

# The arguments must be the same in both modes, so that a pull request warns
# on exactly the findings that stop a release.
FAKE_STATUS=0 run warn fuzz/Cargo.toml --warn unmaintained
warn_args=$(cat "$WORK/args")
FAKE_STATUS=0 run strict fuzz/Cargo.toml --warn unmaintained
strict_args=$(cat "$WORK/args")
want_args='--color
never
--manifest-path
fuzz/Cargo.toml
--all-features
--locked
check
advisories
--deny
index-failure
--warn
unmaintained'
check "warn mode passes the check's arguments" [ "$warn_args" = "$want_args" ]
check "strict mode passes the same arguments" [ "$strict_args" = "$want_args" ]

FAKE_STATUS=0 run warn Cargo.toml
last_args=$(tail -n 4 "$WORK/args")
want_last_args='check
advisories
--deny
index-failure'
check "no extra argument: the check runs only advisories, with a failed index query as a finding" [ "$last_args" = "$want_last_args" ]

run warning Cargo.toml
check "an unknown mode exits 2" [ "$status" -eq 2 ]
check "an unknown mode does not run cargo-deny" [ ! -e "$WORK/args" ]
run warn
check "a missing manifest exits 2" [ "$status" -eq 2 ]

printf '\n%d passed, %d failed\n' "$pass_count" "$fail_count"
if [ "$fail_count" -ne 0 ]; then
  exit 1
fi

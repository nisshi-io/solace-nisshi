#!/usr/bin/env bash
#
# Runs cargo-deny's advisories check on one Cargo workspace, and reports the
# result in the log and in the job summary. The check covers the security
# advisories, the yanked versions and the unmaintained crates that deny.toml
# denies.
#
# Usage: cargo-deny-advisories.sh <warn|strict> <manifest> [<arg>...]
#
# warn: a finding is a warning, and the script exits 0.
# strict: a finding fails the script.
#
# Both modes run the same command, so a run in warn mode warns on exactly the
# findings that fail a run in strict mode. Each <arg> goes to
# `cargo-deny check advisories`.
#
# cargo-deny exits 1 for a finding and also when it cannot fetch the advisory
# database, so the script treats every non-zero exit the same way. The summary
# shows cargo-deny's own lines, which tell the two apart.
#
# Run the self-test:  .github/scripts/cargo-deny-advisories.test.sh
#
# shellcheck disable=SC2016 # the backticks are Markdown, not commands
set -euo pipefail

usage() {
  echo "usage: $0 <warn|strict> <manifest> [<arg>...]" >&2
  exit 2
}

if [ $# -lt 2 ]; then
  usage
fi
MODE=$1
MANIFEST=$2
shift 2
case "$MODE" in
  warn) LEVEL=warning ;;
  strict) LEVEL=error ;;
  *) usage ;;
esac

SUMMARY=${GITHUB_STEP_SUMMARY:-/dev/null}
LOG=$(mktemp)
trap 'rm -f "$LOG"' EXIT

# cargo-deny reports a failed query of the registry index as a warning, and it
# then cannot see a yanked version. `--deny index-failure` makes that failure a
# finding, so a strict run does not pass a lockfile that it could not check.
if cargo-deny --color never --manifest-path "$MANIFEST" --all-features --locked \
  check advisories --deny index-failure "$@" > "$LOG" 2>&1; then
  status=0
else
  status=$?
fi
cat "$LOG"

if [ "$status" -eq 0 ]; then
  printf '`%s`: cargo-deny reported no finding.\n\n' "$MANIFEST" >> "$SUMMARY"
  exit 0
fi

echo "::${LEVEL} title=cargo-deny advisories::${MANIFEST}: cargo-deny exited ${status}. The job summary lists its findings."
{
  printf '### cargo-deny advisories in `%s`\n\n' "$MANIFEST"
  if [ "$MODE" = warn ]; then
    printf 'cargo-deny exited %s. This run does not fail on it, but a release runs the same check and stops on it.\n\n' "$status"
  else
    printf 'cargo-deny exited %s, so this run fails.\n\n' "$status"
  fi
  echo 'To fix a finding, run `cargo update -p <crate>` (add `--manifest-path` for another workspace), or replace the crate. To accept one until its fix lands, add it to `ignore` in `deny.toml` with a reason.'
  echo
  echo '```text'
  # Each finding's first line, and the advisory ID that `ignore` takes. When
  # cargo-deny reports no finding, it failed before the check, for example on
  # the fetch of the advisory database, and its last lines say why.
  if ! grep -E '^(error|warning)\[|├ ID: ' "$LOG"; then
    tail -n 20 "$LOG"
  fi
  echo '```'
  echo
} >> "$SUMMARY"

if [ "$MODE" = strict ]; then
  exit 1
fi

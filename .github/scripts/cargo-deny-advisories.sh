#!/usr/bin/env bash
#
# Runs cargo-deny's advisories check on one Cargo workspace, and reports the
# result in the log and in the job summary. The check covers the security
# advisories, the yanked versions and the unmaintained crates that deny.toml
# denies.
#
# Usage: cargo-deny-advisories.sh <warn|strict> <manifest> [<arg>...]
#
# warn: pull requests, the merge queue and pushes to main. A finding is a
# warning, and the script exits 0. The advisory database changes every day, and
# crates.io yanks happen upstream, so a finding against a crate that main
# already holds would otherwise fail every open pull request at once.
#
# strict: a release. A finding fails the script, so a release does not ship a
# crate with a known advisory or a yanked version.
#
# Each <arg> goes to `cargo-deny check advisories`.
#
# cargo-deny exits 1 for a finding and also when it cannot fetch the advisory
# database, so the script treats every non-zero exit the same way. The summary
# shows cargo-deny's own lines, which tell the two apart.
#
# Run the self-test:  .github/scripts/cargo-deny-advisories.test.sh
#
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

if cargo-deny --color never --manifest-path "$MANIFEST" --all-features --locked check advisories "$@" > "$LOG" 2>&1; then
  status=0
else
  status=$?
fi
cat "$LOG"

if [ "$status" -eq 0 ]; then
  printf '`%s`: no advisory, yanked version or unmaintained crate.\n\n' "$MANIFEST" >> "$SUMMARY"
  exit 0
fi

echo "::${LEVEL} title=cargo-deny advisories::${MANIFEST}: cargo-deny exited ${status}. The job summary lists its findings."
{
  printf '### cargo-deny advisories in `%s`\n\n' "$MANIFEST"
  if [ "$MODE" = warn ]; then
    printf 'cargo-deny exited %s. This run does not fail on it, but a release tag runs the same check and stops on it.\n\n' "$status"
  else
    printf 'cargo-deny exited %s, so the release stops here.\n\n' "$status"
  fi
  echo 'To fix a finding, run `cargo update -p <crate>` (add `--manifest-path` for another workspace), or replace the crate. To accept one until its fix lands, add it to `ignore` in `deny.toml` with a reason.'
  echo
  echo '```text'
  # When cargo-deny reports no finding, it failed before the check, for example
  # on the fetch of the advisory database, and its last lines say why.
  if ! grep -E '^(error|warning)\[' "$LOG"; then
    tail -n 20 "$LOG"
  fi
  echo '```'
  echo
} >> "$SUMMARY"

if [ "$MODE" = strict ]; then
  exit 1
fi

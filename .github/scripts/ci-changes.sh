#!/usr/bin/env bash
#
# Decides whether a pull request needs the Rust jobs in ci.yml,
# dependencies.yml, codeql.yml and fuzz.yml. Reads the PR's changed paths,
# one per line, on stdin and writes `rust=true` or `rust=false` to
# $GITHUB_OUTPUT (stdout when unset). Also writes `client_diff=true` when a
# path is the client trace diff's or the consumer code that it compares, for
# ci.yml's compat-client-diff-librdkafka and compat-client-diff-confluent, and
# `client_diff=false` otherwise.
#
# `rust=false` only when every path is on the skip list below: CI config
# that none of those four workflows reads, and prose. Anything else,
# including an empty list, means `rust=true`, so an unexpected path runs
# the full suite rather than skipping it. The four workflows themselves,
# and the scripts, SQL and local actions their jobs run, are excluded from
# the skip list so a change to them is exercised by the jobs that use them.
#
# The `changes` jobs run the PR base's copy of this script, after its
# ci-changes.test.sh. workflow-lint.yml runs the PR head's test.
#
set -euo pipefail

skippable() {
  case "$1" in
    .github/workflows/ci.yml | .github/workflows/dependencies.yml | .github/workflows/codeql.yml | .github/workflows/fuzz.yml) return 1 ;;
    .github/workflows/scripts/* | .github/scripts/* | .github/actions/*) return 1 ;;
    .github/*) return 0 ;;
    docs/*.md) return 0 ;;
    */*) return 1 ;;
    *.md | LICENSE | NOTICE) return 0 ;;
    *) return 1 ;;
  esac
}

client_diff_path() {
  case "$1" in
    compat/client-diff/* | nisshi-client/* | nisshi-rdkafka/* | nisshi-sans-io/src/consumer.rs | nisshi-sans-io/src/consumer/*) return 0 ;;
    *) return 1 ;;
  esac
}

rust=false
client_diff=false
seen=0
while IFS= read -r path || [ -n "$path" ]; do
  [ -n "$path" ] || continue
  seen=$((seen + 1))
  if [ "$rust" = false ] && ! skippable "$path"; then
    rust=true
    echo "runs Rust jobs: $path"
  fi
  if [ "$client_diff" = false ] && client_diff_path "$path"; then
    client_diff=true
    echo "runs the librdkafka and confluent client diffs: $path"
  fi
done
[ "$seen" -gt 0 ] || { rust=true; client_diff=true; echo "no changed paths listed, running everything"; }

printf 'rust=%s\nclient_diff=%s\n' "$rust" "$client_diff" >> "${GITHUB_OUTPUT:-/dev/stdout}"

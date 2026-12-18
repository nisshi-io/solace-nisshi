#!/usr/bin/env bash
#
# Self-test for check-crates-registered.sh. The regressions that matter are a
# crate missing from crates.io that passes, and a crates.io answer the script
# can't read (an outage, a rate limit) that passes: either one lets a release
# publish the image and the GitHub release, then stop part-way through
# publish-crates.
#
# The cases run against a local HTTP server that serves a fake crates.io API
# from a directory: a crate exists if a file with its name exists.
#
# Run manually:  .github/scripts/check-crates-registered.test.sh
# Runs in CI in workflow-lint.yml's actionlint job.
#
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CHECK="${SCRIPT_DIR}/check-crates-registered.sh"

WORK=$(mktemp -d)
SERVER_PID=
cleanup() {
  if [ -n "$SERVER_PID" ]; then kill "$SERVER_PID" 2>/dev/null || true; fi
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/api/crates"
touch "$WORK/api/crates/nisshi" "$WORK/api/crates/nisshi-broker"

# The server picks a free port and writes it to a file, so that two runs on
# one machine don't collide.
python3 -I - "$WORK/api" "$WORK/port" <<'PY' > "$WORK/server.log" 2>&1 &
import functools, http.server, os, sys
handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=sys.argv[1])
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
with open(sys.argv[2] + ".tmp", "w") as f:
    f.write(str(server.server_address[1]))
os.rename(sys.argv[2] + ".tmp", sys.argv[2])
server.serve_forever()
PY
SERVER_PID=$!
for _ in $(seq 50); do [ -s "$WORK/port" ] && break; sleep 0.1; done
API="http://127.0.0.1:$(cat "$WORK/port")"

pass_count=0
fail_count=0

# expect <case> <want: pass|fail> <api> <pattern> [crate...] - run the script
# with the crates on stdin, one per line, against <api>; assert its exit status
# and that its output matches <pattern>. A failing case names its error text,
# so a case that fails for another reason fails here.
expect() {
  local case="$1" want="$2" api="$3" pattern="$4" got=pass
  shift 4
  printf '%s\n' "$@" | CRATES_IO_API="$api" "$BASH" "$CHECK" > "$WORK/out.log" 2>&1 || got=fail
  if ! grep -q -e "$pattern" "$WORK/out.log"; then got="$got without [$pattern]"; fi
  if [ "$got" = "$want" ]; then
    pass_count=$((pass_count + 1)); printf 'ok   - %s: %s\n' "$case" "$want"
  else
    fail_count=$((fail_count + 1)); printf 'FAIL - %s: want [%s] got [%s]\n' "$case" "$want" "$got"
    sed 's/^/       /' "$WORK/out.log"
  fi
}

expect "every crate exists" pass "$API" 'nisshi-broker is on crates.io' nisshi nisshi-broker
expect "a crate is missing" fail "$API" 'nisshi-new is not on crates.io' nisshi nisshi-new nisshi-broker
expect "the missing crate is named among present ones" fail "$API" '::error::.*nisshi-new' nisshi-new nisshi
expect "an empty list" fail "$API" 'no crate to check'
# Nothing listens on port 1, so curl gets no HTTP status at all.
expect "crates.io unreachable" fail "http://127.0.0.1:1" 'could not tell whether nisshi is on crates.io' nisshi

printf '\n%d passed, %d failed\n' "$pass_count" "$fail_count"
[ "$fail_count" -eq 0 ]

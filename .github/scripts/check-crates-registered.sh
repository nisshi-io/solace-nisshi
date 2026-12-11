#!/usr/bin/env bash
#
# Fails when a crate that the workspace publishes is not on crates.io yet.
# release.yml's `release-tag` job runs it, and publish-image needs that job,
# so a tag that fails publishes nothing. /cut-release runs it before it
# tags, so that a miss costs no version.
#
# publish-crates logs in with trusted publishing, which crates.io sets up
# for a crate only after the crate exists, and which can't create one.
# `cargo publish --workspace` stops at the first crate that it can't upload,
# after the image and the GitHub release are out, and leaves every crate
# after that one unpublished. So a crate owner publishes a new crate's first
# version by hand and adds release.yml as its trusted publisher, before the
# first release that includes it. The script checks only that the crate
# exists: crates.io shows its trusted publishers only to its owners.
#
# Reads the crate names on stdin, one per line, as printed by:
#
#   cargo metadata --no-deps --format-version 1 \
#     | jq -r '.packages[] | select(.publish == null) | .name'
#
# The script also fails when the list is empty, because a check that
# compares nothing would pass, and when crates.io gives an answer other than
# found or not found, such as an outage or a rate limit.
#
# Usage: check-crates-registered.sh < <crate names>
# Test:  .github/scripts/check-crates-registered.test.sh
#
set -euo pipefail

# The tests point the script at a local server instead of crates.io.
API="${CRATES_IO_API:-https://crates.io/api/v1}"

# crates.io refuses a request without a User-Agent that names the client.
USER_AGENT="nisshi-release-check (https://github.com/nisshi-io/solace-nisshi)"

mapfile -t CRATES < <(grep -v '^[[:space:]]*$' || true)
if [ "${#CRATES[@]}" -eq 0 ]; then
  echo "::error::There is no crate to check: the list on stdin is empty."
  exit 1
fi

missing=()
unknown=()
for crate in "${CRATES[@]}"; do
  status=$(curl -s -o /dev/null -w '%{http_code}' -A "$USER_AGENT" \
    --retry 3 --max-time 30 "${API}/crates/${crate}" || true)
  case "$status" in
    200) echo "${crate} is on crates.io" ;;
    404) missing+=("$crate") ;;
    *) unknown+=("${crate} (HTTP status ${status:-none})") ;;
  esac
done

for crate in "${missing[@]}"; do
  echo "::error::${crate} is not on crates.io. A crate owner publishes its first version by hand, then adds release.yml as its trusted publisher, before a release can publish it."
done
for crate in "${unknown[@]}"; do
  echo "::error::The check could not tell whether ${crate%% *} is on crates.io: ${crate#* }. Run it again when crates.io answers."
done

if [ "${#missing[@]}" -gt 0 ] || [ "${#unknown[@]}" -gt 0 ]; then
  echo "::error::Nothing was published. Without this check, publish-crates would stop at the first missing crate, after the image and the GitHub release are out."
  exit 1
fi

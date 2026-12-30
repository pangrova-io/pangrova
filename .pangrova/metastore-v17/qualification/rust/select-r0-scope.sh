#!/usr/bin/env bash
set -euo pipefail
actual="$(git rev-parse HEAD)"
[[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]]
test "$actual" = "$EXPECTED_SHA"
echo "tested-sha=$actual" >> "$GITHUB_OUTPUT"
if [[ "$EVENT_NAME" == pull_request ]]; then
  [[ "$BEFORE_SHA" =~ ^[0-9a-f]{40}$ ]]
  git cat-file -e "$BEFORE_SHA^{commit}"
  # Use the whole branch on readiness, including draft work and large diffs.
  if [[ "$EVENT_ACTION" != synchronize ]]; then
    BEFORE_SHA="$(git merge-base "$BEFORE_SHA" "$actual")"
  fi
  status=0
  git diff --quiet "$BEFORE_SHA" "$actual" -- \
    .pangrova/metastore-v17/qualification/rust \
    .github/workflows/metastore-r0-rust-qualification.yml \
    pangrova-lance/rust-toolchain.toml \
    .pangrova/scripts/proto-descriptor-diff.sh || status=$?
  case "$status" in
    0) old_proto="$(git show "$BEFORE_SHA:pom.xml" | sed -n 's:.*<protobuf.version>\([^<]*\)</protobuf.version>.*:\1:p')"
       new_proto="$(git show "$actual:pom.xml" | sed -n 's:.*<protobuf.version>\([^<]*\)</protobuf.version>.*:\1:p')"
       [[ "$old_proto" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
       [[ "$new_proto" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
       if [[ "$old_proto" == "$new_proto" ]]; then
         echo "selected=false" >> "$GITHUB_OUTPUT"
         echo "R0 probe and actual toolchain inputs unchanged: no new qualification issued."
         exit 0
       fi ;;
    1) ;;
    *) exit "$status" ;;
  esac
fi
echo "selected=true" >> "$GITHUB_OUTPUT"

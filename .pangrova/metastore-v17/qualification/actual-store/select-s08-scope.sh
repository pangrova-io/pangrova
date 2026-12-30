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
    pangrova-metastore/pangrova-metastore-client \
    pangrova-metastore/pangrova-metastore-server \
    .pangrova/metastore-v17/qualification/actual-store \
    .pangrova/metastore-v17/qualification/g6 \
    .github/workflows/metastore-s08-actual-storage-qualification.yml \
    .pangrova/metastore-v17/qualification/rust/Cargo.lock \
    pangrova-lance/rust-toolchain.toml \
    pangrova-protocol/src/main/proto/pangrova/protocol/meta/v1 \
    .pangrova/scripts/proto-descriptors/canonical-v2.descriptor \
    pangrova-protocol/src/main/resources/function-contracts/sql-bindings.json \
    pangrova-protocol/src/main/resources/function-contracts/execution-selection.json \
    pangrova-protocol/src/main/java/org/pangrova/protocol/constants/BuiltInCapabilityIdentifiers.java \
    pangrova-protocol/src/main/java/org/pangrova/protocol/capability/BuiltInCapabilityCatalog.java \
    .pangrova/scripts/proto-descriptor-diff.sh \
    pom.xml || status=$?
  case "$status" in
    0) echo "selected=false" >> "$GITHUB_OUTPUT"
       echo "Actual storage inputs unchanged; no new qualification issued."
       exit 0 ;;
    1) ;;
    *) exit "$status" ;;
  esac
fi
echo "selected=true" >> "$GITHUB_OUTPUT"

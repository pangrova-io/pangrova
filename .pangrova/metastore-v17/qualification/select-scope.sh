#!/usr/bin/env bash
# One checkout selects independent consumers of the same head revision.
set -euo pipefail
head=$(git rev-parse HEAD)
test "$EXPECTED_SHA" = "$head"
echo "tested-sha=$head" >> "$GITHUB_OUTPUT"
if [[ "$EVENT_NAME" == workflow_dispatch ]]; then
  case "$SUITE" in all|storage|authority|platform|advisory) ;; *) exit 1 ;; esac
  for job in storage authority platform advisory; do
    if [[ "$SUITE" == all || "$SUITE" == "$job" ]]; then
      echo "$job=true"
    else
      echo "$job=false"
    fi
  done >> "$GITHUB_OUTPUT"
  exit 0
fi

test "$EVENT_NAME" = pull_request
[[ "$BEFORE_SHA" =~ ^[0-9a-f]{40}$ ]] || exit 1
base=$BEFORE_SHA
if [[ "$EVENT_ACTION" != synchronize ]]; then
  base=$(git merge-base "$base" "$head")
fi
probe=.pangrova/metastore-v17/qualification
changed() {
  local status=0
  git diff --quiet "$base" "$head" -- .github/workflows/metastore-qualification.yml \
    "$probe/select-scope.sh" "$@" || status=$?
  case "$status" in
    0) echo false ;;
    1) echo true ;;
    *) exit "$status" ;;
  esac
}
shared=(pangrova-lance/rust-toolchain.toml .pangrova/scripts/proto-descriptor-diff.sh)
server=("${shared[@]}" .pangrova/scripts/build-ci-metaserver.sh .pangrova/scripts/qualify-metastore-authority.py
  .mvn "$probe/actual-store/verify-build-provenance.py" pangrova-common pangrova-protocol
  pangrova-metastore/pangrova-metastore-server pangrova-metastore/pangrova-metastore-api
  pangrova-metastore/pangrova-metastore-client pangrova-metastore/pom.xml
  pangrova-testing/pangrova-testing-kit pangrova-coordination/pangrova-coordination-api
  pangrova-execution/pangrova-execution-api pangrova-coordination/pom.xml pangrova-execution/pom.xml
  pangrova-testing/pom.xml pom.xml)
advisory=$(changed "$probe/advisory" "$probe/rust/Cargo.lock")
platform=$(changed "$probe/rust" "${shared[@]}")
parent=$(changed pom.xml)
if [[ "$platform" == false && "$parent" == true ]]; then
  proto() { git show "$1:pom.xml" | sed -n 's:.*<protobuf.version>\([^<]*\)</protobuf.version>.*:\1:p'; }
  old=$(proto "$base")
  new=$(proto "$head")
  [[ "$old" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ && "$new" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || exit 1
  if [[ "$old" != "$new" ]]; then platform=true; fi
fi
storage=$(changed "${server[@]}" "$probe/actual-store" "$probe/g6" "$probe/rust/Cargo.lock" \
  .pangrova/scripts/proto-descriptors)
# The Coordinator reactor pulls in multiple domains. Use Git's full change list, including
# deleted paths, instead of truncating a large PR at the first 300 files.
authority=$(changed "${server[@]}" .pangrova/scripts/tests/test_metastore_authority_qualification.py \
  pangrova-metastore pangrova-generation pangrova-indexing pangrova-server pangrova-coordination \
  pangrova-metadata pangrova-ai pangrova-security ':(glob)**/pom.xml' ':(glob)pangrova-*/**/src/main/java/**')
printf 'storage=%s\nauthority=%s\nplatform=%s\nadvisory=%s\n' "$storage" "$authority" "$platform" "$advisory" >> "$GITHUB_OUTPUT"

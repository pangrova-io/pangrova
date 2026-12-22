#!/usr/bin/env bash
# Benchmark the target parent of GitHub's exact synthetic pull-request merge.
set -euo pipefail

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

[[ $# == 3 ]] || die "Expected merge SHA, event base SHA and event head SHA"
merge_sha="$1"
event_base="$2"
event_head="$3"
for revision in "$merge_sha" "$event_base" "$event_head"; do
  [[ "$revision" =~ ^[0-9a-f]{40}$ ]] || die "Expected a complete commit SHA"
done
[[ "$(git rev-parse HEAD)" == "$merge_sha" ]] || die "Unexpected checked-out revision"
mapfile -t parents < <(git cat-file commit "$merge_sha" | sed -n '/^$/q; s/^parent //p')
[[ "${#parents[@]}" == 2 ]] || die "Expected exactly two parents on the PR merge revision"
[[ "${parents[1]}" == "$event_head" ]] || die "Merge revision second parent does not match PR head"
git merge-base --is-ancestor "$event_base" "${parents[0]}" ||
  die "Event base is not an ancestor of the merge revision's target parent"
printf '%s\n' "${parents[0]}"

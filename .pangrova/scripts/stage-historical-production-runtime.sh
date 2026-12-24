#!/usr/bin/env bash
# Stage the one pre-strict P1 runtime used by the historical upgrade qualification.
# The caller must download a verified immutable artifact from the pinned producer.
# This helper never installs the historical JAR classifier into the current reactor.
set -euo pipefail
export LC_ALL=C
readonly historical_commit='c45fc83a43efd22dd7f4dcdeb48ade33f9196d55'
[[ $# -eq 5 ]] || {
    echo 'Expected archive, archive SHA-256, historical image ID, pinned checkout, empty stage directory' >&2
    exit 1
}
archive="$1"
archive_sha="$2"
image_id="$3"
checkout="$4"
stage="$5"
[[ -f "$archive" && ! -L "$archive" && "$archive_sha" =~ ^[0-9a-f]{64}$ && "$image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || {
    echo 'Invalid historical archive or immutable digest' >&2
    exit 1
}
[[ -d "$stage" && ! -L "$stage" && -z "$(find "$stage" -mindepth 1 -maxdepth 1 -print -quit)" ]] || {
    echo 'Historical stage directory must exist and be empty' >&2
    exit 1
}
[[ -d "$checkout" && "$(git -C "$checkout" rev-parse HEAD)" == "$historical_commit" ]] || {
    echo 'Historical checkout is not the pinned pre-strict commit' >&2
    exit 1
}
[[ -z "$(git -C "$checkout" status --porcelain --untracked-files=no)" ]] || {
    echo 'Historical checkout contains tracked edits' >&2
    exit 1
}
actual_archive_sha=$(sha256sum "$archive" | cut -d ' ' -f 1)
[[ "$actual_archive_sha" == "$archive_sha" ]] || {
    echo 'Historical image archive digest mismatch' >&2
    exit 1
}
# Load only after all independent archive and old source identity checks pass.
docker image load --input "$archive" >&2
[[ "$(docker image inspect --format '{{.Id}}' "$image_id")" == "$image_id" &&
    "$(docker image inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' "$image_id")" == "$historical_commit" ]] || {
    echo 'Historical image ID or source-revision label mismatch' >&2
    exit 1
}
# The pinned prior source owns the canonical staging/provenance implementation.
# It independently checks the exact image ID, revision, runtime inventory and JNI.
bash "$checkout/.pangrova/scripts/stage-production-regression-native.sh" "$image_id" "$stage" "$historical_commit"

#!/usr/bin/env bash
# Compile only the three exact prior test fixture families against the sealed prior role JARs.
set -euo pipefail
export LC_ALL=C
[[ $# -eq 3 ]]
prior=$(realpath "$1")
stage=$(realpath "$2")
classes=$(realpath "$3")
source_commit=c45fc83a43efd22dd7f4dcdeb48ade33f9196d55
[[ "$(git -C "$prior" rev-parse HEAD)" == "$source_commit" ]]
[[ -z "$(git -C "$prior" status --porcelain --untracked-files=no)" ]]
[[ -d "$classes" && -z "$(find "$classes" -mindepth 1 -maxdepth 1 -print -quit)" ]]
(cd "$stage" && sha256sum -c runtime.sha256) >&2

role_cp() {
    local role="$1" name jar cp=''
    while IFS= read -r name || [[ -n "$name" ]]; do
        [[ "$name" =~ ^[A-Za-z0-9_.+-]+\.jar$ ]]
        jar="$stage/lib/$role/$name"
        [[ -f "$jar" && ! -L "$jar" ]]
        cp="${cp:+$cp:}$jar"
    done < "$stage/lib/$role/classpath.list"
    [[ -n "$cp" ]]
    printf '%s\n' "$cp"
}
coordinator="$prior/pangrova-server/pangrova-server-coordinator/src/test/java/org/pangrova/server/coordinator/bootstrap/ManagedBlobQualificationMain.java"
retained="$prior/pangrova-coordination/pangrova-coordination-control/src/test/java/org/pangrova/coordinator/metadata/ManagedBlobRetainedQualification.java"
worker="$prior/pangrova-server/pangrova-server-worker/src/test/java/org/pangrova/server/worker/bootstrap/OssRetainedMediaQualificationWorkerMain.java"
javac --release 17 -proc:none -cp "$(role_cp coordinator)" -d "$classes" "$coordinator" "$retained"
javac --release 17 -proc:none -cp "$(role_cp worker)" -d "$classes" "$worker"
printf '%s\n' "$source_commit" > "$classes/source.commit"
(
  cd "$classes"
  find . -type f \( -name '*.class' -o -name 'source.commit' \) -printf '%P\0' | sort -z | xargs -0 sha256sum > SHA256SUMS
  sha256sum -c SHA256SUMS
) >&2

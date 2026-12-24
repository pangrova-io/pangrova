#!/usr/bin/env bash
# Repackage only the separate prior runtime classifier, never install into current reactor.
set -euo pipefail
export LC_ALL=C
[[ $# -eq 3 ]]
prior=$(realpath "$1")
canonical=$(realpath "$2")
linked=$(realpath "$3")
source_commit=c45fc83a43efd22dd7f4dcdeb48ade33f9196d55
[[ "$(git -C "$prior" rev-parse HEAD)" == "$source_commit" ]]
[[ -z "$(git -C "$prior" status --porcelain --untracked-files=no)" ]]
[[ "$(cat "$linked/source.commit")" == "$source_commit" ]]
grep -Fx "source.commit=$source_commit" "$canonical/image-provenance.properties" >&2
(cd "$canonical" && sha256sum -c runtime.sha256) >&2
(cd "$linked" && sha256sum -c SHA256SUMS) >&2
grep -Fx 'CMAKE_BUILD_TYPE:STRING=Release' "$linked/CMakeCache.txt" >&2
grep -Fx 'PANGROVA_LINK_OSS_READER:BOOL=ON' "$linked/CMakeCache.txt" >&2
linked_sha=$(sha256sum "$linked/libpangrova_native.so" | cut -d ' ' -f1)
canonical_sha=$(sed -n 's/^native.sha256=//p' "$canonical/image-provenance.properties")
[[ "$canonical_sha" =~ ^[0-9a-f]{64}$ && "$linked_sha" != "$canonical_sha" ]]
stage=$(mktemp -d "${RUNNER_TEMP:-/tmp}/pangrova-historical-oss-runtime.XXXXXXXX")
cp -al "$canonical/lib" "$canonical/cli" "$canonical/shuffle" "$stage/"
cd "$prior"
# Use the historical checkout's packaging only, not any current classifier install.
MAVEN_ARGS="-C --global-settings $prior/.mvn/ci-settings.xml" mvn -B clean package -pl pangrova-bundle -DskipTests \
  -Dnative.platform.classifier=linux-x86_64 -Dnative.resource.os=linux \
  -Dnative.resource.arch=x86_64 -Dnative.resource.dir="$linked" \
  -Dnative.library.path="$linked/libpangrova_native.so" >&2
shopt -s nullglob
bundles=(pangrova-bundle/target/pangrova-bundle-*-linux-x86_64.jar)
[[ ${#bundles[@]} -eq 1 ]]
bundle="${bundles[0]}"
name="$(basename "$bundle")"
[[ -f "$stage/lib/$name" && -f "$stage/lib/worker/$name" ]]
while IFS= read -r -d '' destination; do
    cp "$bundle" "$destination.qualification"
    mv "$destination.qualification" "$destination"
done < <(find "$stage/lib" -name "$name" -type f -print0)
python3 deploy/docker/freeze-runtime.py "$stage" true "$name" \
  META-INF/native/linux/x86_64/libpangrova_native.so "$linked/libpangrova_native.so" >&2
(cd "$canonical" && sha256sum -c runtime.sha256) >&2
printf '%s\n' "$stage"

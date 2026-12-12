#!/usr/bin/env bash
# Usage: stage-local-runtime.sh <Release-native-build-dir> <empty-stage-dir> [--skip-maven] [--isolated-connector-candidate]
#
# Freeze the packaged role classpaths, the classifier Native bundle and its SHA-256 manifest
# from this workstation instead of from a production image. The bundled layout and inventory
# order are identical to stage-production-regression-native.sh. The explicit private candidate
# additionally freezes each role's plugin closure. The independent-process E2E consumers
# (LocalRuntimeArtifacts) verify the selected layout with the same release identity rules.
set -euo pipefail
export LC_ALL=C

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
[[ $# -ge 2 && $# -le 4 ]] || die "Usage: $0 <Release-native-build-dir> <empty-stage-dir> [--skip-maven] [--isolated-connector-candidate]"
resolve() { [[ -d "$1" ]] && (cd "$1" && pwd) || { printf 'ERROR: Missing directory: %s\n' "$1" >&2; return 1; }; }
build_dir="$(resolve "${1%/}")"
stage="$(resolve "${2%/}")"
shift 2
skip_maven=""
isolated_candidate=false
for option in "$@"; do
    case "$option" in
        --skip-maven)
            [[ "$skip_maven" == "" ]] || die "Duplicate argument: $option"
            skip_maven=--skip-maven ;;
        --isolated-connector-candidate)
            [[ "$isolated_candidate" == false ]] || die "Duplicate argument: $option"
            isolated_candidate=true ;;
        *) die "Unknown argument: $option" ;;
    esac
done

case "$(uname -s)" in
    Darwin) resource_os=osx; library_suffix=dylib ;;
    Linux) resource_os=linux; library_suffix=so ;;
    *) die "Unsupported platform: $(uname -s)" ;;
esac
case "$(uname -m)" in
    arm64|aarch64) resource_arch=aarch64; classifier_arch=aarch_64 ;;
    x86_64|amd64) resource_arch=x86_64; classifier_arch=x86_64 ;;
    *) die "Unsupported architecture: $(uname -m)" ;;
esac
classifier="${resource_os}-${classifier_arch}"
library="libpangrova_native.${library_suffix}"
native_library="$build_dir/$library"
native_entry="META-INF/native/${resource_os}/${resource_arch}/${library}"

[[ -f "$native_library" ]] || die "Missing Native library: $native_library"
grep -Fx 'CMAKE_BUILD_TYPE:STRING=Release' "$build_dir/CMakeCache.txt" >/dev/null \
    || die "The Native build directory is not a Release CMake build"
[[ -d "$stage" && -z "$(find "$stage" -mindepth 1 -maxdepth 1 -print -quit)" ]] \
    || die "Stage directory must exist and be empty: $stage"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"
maven_python="${PANGROVA_FUNCTION_CONTRACT_PYTHON:-python3.12}"

if [[ "$skip_maven" != --skip-maven ]]; then
    bash pangrova-worker-native/bin/package-native-lib.sh "$native_library"
    echo "Building the ${classifier} Native classifier bundle"
    mvn -B -q -pl pangrova-native-bundle -am package -DskipTests \
        -Dpangrova.function-contract.python="$maven_python" \
        -Dnative.platform.classifier="$classifier" \
        -Dnative.resource.os="$resource_os" -Dnative.resource.arch="$resource_arch" \
        -Dnative.resource.dir="$build_dir" -Dnative.library.path="$native_library"
    bundle_target=($(ls pangrova-native-bundle/target/pangrova-native-bundle-*-"$classifier".jar))
    [[ ${#bundle_target[@]} -eq 1 ]] || die "Expected exactly one ${classifier} classifier bundle"
    bundle="${bundle_target[0]}"
    mvn -B -q install:install-file -Dfile="$bundle" -DpomFile=pangrova-native-bundle/pom.xml \
        -Dclassifier="$classifier" -Dpackaging=jar
    echo "Installing the Native-runtime role reactor"
    mvn -B -q -Pnative-runtime -DskipTests \
        -Dpangrova.function-contract.python="$maven_python" \
        -pl pangrova-standalone,pangrova-client/pangrova-client-cli,pangrova-shuffle/pangrova-shuffle-service,pangrova-connector/pangrova-connector-iceberg,pangrova-connector/pangrova-connector-paimon,pangrova-connector/pangrova-connector-lance,'!pangrova-native-bundle' \
        -am install
fi

mkdir -p "$stage/lib" "$stage/cli" "$stage/shuffle"
if [[ "$isolated_candidate" == true ]]; then
    python3 deploy/docker/stage-role-classpaths.py . "$stage/lib" \
        --install-isolated-iceberg --install-isolated-lance --install-isolated-paimon
else
    python3 deploy/docker/stage-role-classpaths.py . "$stage/lib"
fi
cli_exec=("$root"/pangrova-client/pangrova-client-cli/target/pangrova-client-cli-*-exec.jar)
shuffle_exec=("$root"/pangrova-shuffle/pangrova-shuffle-service/target/pangrova-shuffle-service-*-exec.jar)
[[ ${#cli_exec[@]} -eq 1 && ${#shuffle_exec[@]} -eq 1 ]] || die "Missing the CLI or Shuffle executable"
cp "${cli_exec[0]}" "$stage/cli/"
cp "${shuffle_exec[0]}" "$stage/shuffle/"

bundle_name="$(basename "$root"/pangrova-native-bundle/target/pangrova-native-bundle-*-"$classifier".jar)"
[[ -f "$stage/lib/$bundle_name" && -f "$stage/lib/worker/$bundle_name" ]] \
    || die "The ${classifier} classifier is absent from the staged role classpaths"
expected_sha="$(python3 - "$stage" "$isolated_candidate" "$bundle_name" "$native_entry" "$native_library" <<'PY'
import hashlib
import sys
import zipfile
from pathlib import Path

stage = Path(sys.argv[1]).resolve()
isolated_candidate = sys.argv[2] == "true"
bundle_name, native_entry, native_library = sys.argv[3:]
inventory = []


def frozen(directory):
    return sorted(directory.glob("*.jar")) if directory.is_dir() else []


def digest(stream):
    sha256 = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        sha256.update(chunk)
    return sha256.hexdigest()


def file_digest(path):
    with path.open("rb") as artifact:
        return digest(artifact)


with zipfile.ZipFile(stage / "lib" / bundle_name) as bundle:
    with bundle.open(native_entry) as library:
        native_sha = digest(library)
expected_sha = file_digest(Path(native_library))
if native_sha != expected_sha:
    raise SystemExit("ERROR: Staged classifier JNI differs from the Release Native library")


cli = frozen(stage / "cli")
if len(cli) != 1:
    raise SystemExit("Stage must contain exactly one CLI executable")
inventory.extend(cli)
inventory.extend(frozen(stage / "lib"))
roles = ("coordinator", "worker", "standalone") if isolated_candidate else ("coordinator", "worker")
for role in roles:
    role_dir = stage / "lib" / role
    jars = frozen(role_dir)
    listed = [role_dir / name for name in (role_dir / "classpath.list").read_text().split()]
    if sorted(listed) != jars or len(set(listed)) != len(listed):
        raise SystemExit(f"Role classpath differs from its inventory: {role}")
    inventory.append(role_dir / "classpath.list")
    inventory.extend(jars)
    if isolated_candidate:
        for plugin in sorted((role_dir / "plugins").iterdir()):
            inventory.extend(frozen(plugin))
inventory.extend(frozen(stage / "shuffle"))
# Check each distinct JAR once. Role classpaths can hard-link the same archive.
checked_jars = set()
for path in inventory:
    if path.suffix != ".jar":
        continue
    stat = path.stat()
    identity = (stat.st_dev, stat.st_ino)
    if identity in checked_jars:
        continue
    checked_jars.add(identity)
    with zipfile.ZipFile(path) as jar:
        if native_entry in jar.namelist():
            with jar.open(native_entry) as library:
                if digest(library) != expected_sha:
                    raise SystemExit(f"ERROR: Stale canonical Native resource in {path}")
manifest = stage / "runtime.sha256"
manifest.write_text("".join(f"{file_digest(path)}  {path.relative_to(stage)}\n" for path in inventory))
print(expected_sha)
PY
)"

cat <<EOF
Frozen local runtime staged in: $stage
Native library SHA-256: $expected_sha
Run the independent-process suites with:
  -Dpangrova.e2e.local.lib-dir="$stage/lib" \
  -Dpangrova.e2e.local.native-lib="$native_library" \
  -Dpangrova.e2e.local.jar-manifest="$stage/runtime.sha256"
EOF

if [[ "$isolated_candidate" == true ]]; then
    printf 'And add the explicit private-role candidate property:\n  -Dpangrova.e2e.local.isolated-connector-candidate=true\n'
fi

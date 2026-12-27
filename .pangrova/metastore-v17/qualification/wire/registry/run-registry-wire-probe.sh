#!/usr/bin/env bash
# One current product build supplies both the Rust RPC types and the Java descriptor.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
root="$(cd "$here/../../../../.." && pwd -P)"
store="$root/pangrova-metastore/pangrova-metastore-server"
: "${OUT:?new empty output directory required}"
: "${JAVA_HOME:?absolute JDK 17 home required}"
: "${PROTOC:?absolute protoc 36.2 executable required}"
: "${PROTOBUF_JAVA:?absolute protobuf-java 4.36.2 jar required}"
export PROTOC
export RUSTC="${RUSTC:-rustc}"
python="${PYTHON:-python3}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd -P)"
if [[ -n "$(find "$OUT" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "Output directory must be empty" >&2
    exit 1
fi

# Use the workspace toolchain for Cargo and the standalone test driver.
cd "$store"
[[ "$("$JAVA_HOME/bin/javac" -version)" == 'javac 17.'* ]]
[[ "$("$PROTOC" --version)" == 'libprotoc 36.2' ]]
[[ "$("$RUSTC" --version)" == 'rustc 1.98.1 '* ]]
host="$("$RUSTC" -vV | sed -n 's/^host: //p')"
[[ -n "$host" ]]
"$python" -B - "$PROTOBUF_JAVA" "$here/vector-sha256.tsv" <<'PY'
import hashlib
from pathlib import Path
import sys
import zipfile

if sys.version_info < (3, 11):
    raise SystemExit("Python 3.11 or newer required")
with zipfile.ZipFile(sys.argv[1]) as jar:
    fields = jar.read("META-INF/MANIFEST.MF").splitlines()
    if b"Bundle-Version: 4.36.2" not in fields or b"Bundle-SymbolicName: com.google.protobuf" not in fields:
        raise SystemExit("Expected the protobuf-java 4.36.2 runtime")
golden = Path(sys.argv[2]).read_bytes()
if hashlib.sha256(golden).hexdigest() != "a674279117427bc64d03114a777ae890f6f25b18fda94d3239f6fde76c980f55":
    raise SystemExit("Original Registry vector manifest changed")
PY

# Explicit host target separates normal libraries from build-script dependencies.
# A private empty target prevents stale artifacts from another feature set.
mkdir "$OUT"/{generated-java,classes,tmp}
export TMPDIR="$OUT/tmp"
"${CARGO:-cargo}" build --manifest-path "$store/Cargo.toml" --locked --offline \
    --package meta-protocol --features rpc --target "$host" --target-dir "$OUT/target"
target="$OUT/target/$host/debug"
deps="$target/deps"
only_file() {
    if [[ $# -ne 1 || ! -f "$1" ]]; then
        printf 'Expected one product build output, got %s\n' "$*" >&2
        return 1
    fi
    printf '%s\n' "$1"
}
descriptor="$(only_file "$target"/build/meta-protocol-*/out/meta-v1.descriptor)"
prost="$(only_file "$deps"/libprost-*.rlib)"
sha2="$(only_file "$deps"/libsha2-*.rlib)"
protocol="$(only_file "$target/libmeta_protocol.rlib")"
cp "$descriptor" "$OUT/actual.descriptor"
# The target libraries reference procedural macros built for the host.
"$RUSTC" --edition=2021 --target "$host" -D warnings \
    -L "dependency=$deps" -L "dependency=$OUT/target/debug/deps" \
    --extern "prost=$prost" --extern "sha2=$sha2" \
    --extern "meta_protocol=$protocol" "$here/registry_wire_oracle.rs" \
    -o "$OUT/registry-wire-oracle"

# Match meta-protocol/build.rs discovery, then generate Java directly from
# that build's descriptor. No independent Rust schema or bindings are built.
cd "$OUT"
proto="$root/pangrova-protocol/src/main/proto"
files=()
for source in "$proto"/pangrova/protocol/meta/v1/*.proto; do
    files+=("${source#"$proto"/}")
done
"$PROTOC" --descriptor_set_in=actual.descriptor --java_out=generated-java "${files[@]}"
cp "$here/RegistryWireOracle.java" .
find generated-java -name '*.java' -print > java-sources.txt
"$JAVA_HOME/bin/javac" --release 17 -encoding UTF-8 -cp "$PROTOBUF_JAVA" \
    -d classes @java-sources.txt RegistryWireOracle.java
oracle=("$JAVA_HOME/bin/java" -Dfile.encoding=UTF-8 -cp "classes:$PROTOBUF_JAVA" RegistryWireOracle)
"${oracle[@]}" java-vectors.tsv
./registry-wire-oracle java-vectors.tsv rust-vectors.tsv
"${oracle[@]}" check rust-vectors.tsv
cmp java-vectors.tsv rust-vectors.tsv
"$python" -B - "$here/vector-sha256.tsv" "$store/Cargo.lock" "$protocol" <<'PY'
import hashlib
from pathlib import Path
import sys

rows = []
for line in Path("rust-vectors.tsv").read_text(encoding="utf-8").splitlines():
    name, kind, expected, raw = line.split("\t")
    data = bytes.fromhex(raw)
    rows.append(f"{name}\t{kind}\t{expected}\t{len(data)}\t{hashlib.sha256(data).hexdigest()}")
if len(rows) != 66 or ("\n".join(rows) + "\n").encode() != Path(sys.argv[1]).read_bytes():
    raise SystemExit("Generated Registry vectors differ from the original 66 identities")
for path in [Path(sys.argv[2]), Path("actual.descriptor"), Path(sys.argv[3])]:
    print(hashlib.sha256(path.read_bytes()).hexdigest(), path.name)
print("66 exact reciprocal Registry vectors and 2 strict fixture controls passed.")
PY

#!/usr/bin/env bash
# Evidence-only isolated generated wire test, no product service/authority.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
shared="${S05_WIRE_DIR:-$(dirname "$here")}"
: "${SOURCE_REPO:?exact original Pangrova Git checkout required}"
: "${OUT:?new empty output directory required}"
: "${PROTOC:?pinned protoc36.2 required}"
: "${JAVA_HOME:?pinned JDK17 required}"
: "${ORIGINAL_JAVA_CP_FILE:?path containing original generated Java, actual Native catalogue test-kit and pinned dependencies classpath}"
: "${RUSTC:?pinned Rust1.98.1 required}"
: "${R0_LOCK:?exact locked R0 probe Cargo.lock required}"
: "${RUST_DEPS:?read-only dependency directory from exact locked R0 probe required}"
: "${PROST_RLIB:?matching Prost0.14.6 runtime required}"
: "${PROST_BUILD_RLIB:?matching Prost-build0.14.6 required}"
export PROTOC
base=21d5bdfc80b46f3a6c75f0af0f29e894badd2674
[[ "$("$PROTOC" --version)" == 'libprotoc 36.2' ]]
[[ "$("$RUSTC" --version)" == 'rustc 1.98.1 '* ]]
[[ "$("$JAVA_HOME/bin/javac" -version)" == 'javac 17.'* ]]
proto_root="$SOURCE_REPO/pangrova-protocol/src/main/proto"
anchor="$proto_root/pangrova/protocol/meta/v1/meta_service.proto"
types="$proto_root/pangrova/protocol/meta/v1/meta_types.proto"
python3 - "$R0_LOCK" "$anchor" "$types" "$shared/AnchorWireOracle.java" <<'CHECK'
import hashlib, pathlib, sys
expected = ("47b81c7b392c15c10f58b0208d5960c2a5245cece994958d1a2ac3173b2be4b2",
            "fd6cb739d5232d934dc102e0533fadd9d236cf23126381834237833651bcaa56",
            "afbf992d1f11432d40d334fd10b6b38806f6cb15cf8b1582d941f91eebf68d97",
            "aa5f5bd17e6f3c7cd6587fb72f8f1711913d3685fd297d4021ce32a7667c7e3e")
for path, digest in zip(sys.argv[1:], expected):
    if hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest() != digest:
        raise SystemExit("Pinned original dependency/shared candidate mismatch")
CHECK
mkdir -p "$OUT"
[[ -z "$(find "$OUT" -mindepth 1 -maxdepth 1 -print -quit)" ]] || { echo 'Output directory must be empty'; exit 1; }
OUT="$(cd "$OUT" && pwd)"
mkdir -p "$OUT"/{java-generated,rust-generated,classes,original,results,tmp}
export TMPDIR="$OUT/tmp"
fixture="$here/proto/pangrova/protocol/meta/v1/worker_contract_fixture.proto"
"$PROTOC" -I "$here/proto" -I "$proto_root" --java_out="$OUT/java-generated" --descriptor_set_out="$OUT/results/worker.descriptor" --include_imports "$fixture" "$anchor" "$types"
# Descriptor includes both file entries because anchor is also requested for Java generation.
# Compare descriptor of fixture+import only (same official canonical source order as frozen evidence).
"$PROTOC" -I "$here/proto" -I "$proto_root" --descriptor_set_out="$OUT/results/worker.descriptor" --include_imports "$fixture"
python3 - "$OUT/results/worker.descriptor" <<'CHECK'
import hashlib, pathlib, sys
if hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() != "e6e0df72ec474ef50971f2c8a3dcd8927b5713856c186cf9d1aab7d6e40da393":
    raise SystemExit("Worker descriptor mismatch")
CHECK
while IFS=$'\t' read -r blob path; do
  [[ "$(git -C "$SOURCE_REPO" rev-parse "$base:$path")" == "$blob" ]]
  git -C "$SOURCE_REPO" show "$base:$path" > "$OUT/original/${path##*/}"
done < "$here/source-manifest.tsv"
# Java argfiles keep the actual (possibly long) original dependency path out of argv.
python3 - "$OUT" "$here" "$shared" "$ORIGINAL_JAVA_CP_FILE" <<'ARGS'
import pathlib, sys
out, here, shared, cpfile = map(pathlib.Path,sys.argv[1:])
cp=cpfile.read_text().strip()
def put(name,args):
    (out/name).write_text("\n".join('"'+str(x).replace("\\","\\\\").replace('"','\\"')+'"' for x in args)+"\n")
put("compile.args",["--release","17","-cp",cp,"-d",out/"classes",
                     *sorted((out/"java-generated").rglob("*.java")),
                     *sorted((out/"original").glob("*.java")),
                     shared/"AnchorWireOracle.java",here/"WorkerWireOracle.java"])
put("java.args",["-cp",str(out/"classes")+":"+cp,"WorkerWireOracle",out/"results"])
put("reverse.args",["-cp",str(out/"classes")+":"+cp,"WorkerWireOracle","check",out/"results/rust-vectors.tsv"])
ARGS
"$JAVA_HOME/bin/javac" @"$OUT/compile.args"
"$RUSTC" --edition=2021 -D warnings "$here/gen.rs" -L "dependency=$RUST_DEPS" --extern "prost_build=$PROST_BUILD_RLIB" -o "$OUT/gen"
"$OUT/gen" "$here/proto" "$proto_root" "$OUT/rust-generated" "$fixture" "$anchor"
cp "$here/worker_wire_oracle.rs" "$OUT/worker_wire_oracle.rs"
"$RUSTC" --edition=2021 -D warnings "$OUT/worker_wire_oracle.rs" -L "dependency=$RUST_DEPS" --extern "prost=$PROST_RLIB" -o "$OUT/worker-wire-oracle"
"$JAVA_HOME/bin/java" @"$OUT/java.args"
"$OUT/worker-wire-oracle" "$OUT/results"
"$JAVA_HOME/bin/java" @"$OUT/reverse.args"
python3 - "$OUT/results" "$here/vector-sha256.tsv" <<'CHECK'
import hashlib, pathlib, sys
base, expected=map(pathlib.Path,sys.argv[1:])
out=[]
for origin in ("java","rust"):
    for line in (base/(origin+"-vectors.tsv")).read_text().splitlines():
        name,result,digest=line.split("\t");raw=bytes.fromhex(digest)
        out.append(f"{origin}\t{name}\t{result}\t{len(raw)}\t{hashlib.sha256(raw).hexdigest()}")
if "\n".join(out)+"\n" != expected.read_text():
    raise SystemExit("Worker cross-language vector mismatch")
print("49 reciprocal generated vectors matched; no product runtime qualification")
CHECK

#!/usr/bin/env bash
# Ordinary compatibility regression tests on an isolated synthetic schema.
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
TEST_TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TEST_TMP_DIR}"' EXIT

python3 - "${ROOT_DIR}" "${TEST_TMP_DIR}" <<'PY'
from pathlib import Path
import os
import re
import shutil
import subprocess
import sys

source, root = map(Path, sys.argv[1:])
scripts = root / ".pangrova/scripts"
goldens = scripts / "proto-descriptors"
proto_root = root / "pangrova-protocol/src/main/proto/pangrova/protocol/v2"
proto_root.mkdir(parents=True)
(root / "pangrova-protocol/src/main/proto-imports").mkdir()
goldens.mkdir(parents=True)
for name in ("proto-descriptor-diff.sh", "ProtoDescriptorManifest.java"):
    shutil.copyfile(source / ".pangrova/scripts" / name, scripts / name)
shutil.copyfile(source / "pom.xml", root / "pom.xml")
# The real gate now requires both canonical protocol families. Preserve actual
# Meta v1 sources and committed goldens while mutating the isolated synthetic v2.
meta_path = Path("pangrova-protocol/src/main/proto/pangrova/protocol/meta/v1")
meta_root = root / meta_path
shutil.copytree(source / meta_path, meta_root)
meta_raw = goldens / "canonical-meta-v1.descriptor"
meta_semantic = goldens / "canonical-meta-v1.semantic.txt"
for name in (meta_raw.name, meta_semantic.name):
    shutil.copyfile(source / ".pangrova/scripts/proto-descriptors" / name, goldens / name)
original_meta_raw = meta_raw.read_bytes()
original_meta_semantic = meta_semantic.read_bytes()

schema = """
syntax = "proto3";
package pangrova.protocol.v2;
option java_package = "org.pangrova.contract";
enum Color {
    COLOR_UNKNOWN = 0;
    COLOR_BLUE = 1;
}
message Contract {
    string value = 1;
    int32 count = 2;
    optional int32 maybe = 3;
    oneof choice {
        string tag = 4;
        int32 index = 5;
    }
    reserved 8, 9;
    reserved "retired";
}
"""
proto = proto_root / "fixture.proto"
raw = goldens / "canonical-v2.descriptor"
semantic = goldens / "canonical-v2.semantic.txt"
gate = scripts / "proto-descriptor-diff.sh"


def run(*args):
    return subprocess.run(["bash", str(gate), *args], text=True, capture_output=True)


def require(result, expected):
    if result.returncode != expected:
        raise AssertionError((expected, result.args, result.returncode, result.stdout, result.stderr))


proto.write_text(schema)
require(run("--update"), 0)
original_raw, original_semantic = raw.read_bytes(), semantic.read_bytes()
assert meta_raw.read_bytes() == original_meta_raw and meta_semantic.read_bytes() == original_meta_semantic
require(run(), 0)
require(run("--update"), 0)
assert raw.read_bytes() == original_raw and semantic.read_bytes() == original_semantic, "Nondeterministic generation"

mutations = (
    ("field-number", "string value = 1;", "string value = 7;"),
    ("field-type", "int32 count = 2;", "int64 count = 2;"),
    ("presence", "optional int32 maybe = 3;", "int32 maybe = 3;"),
    ("oneof", "        int32 index = 5;\n    }", "    }\n    int32 index = 5;"),
    ("reserved", "reserved 8, 9;", "reserved 8, 10;"),
    ("enum", "COLOR_BLUE = 1;", "COLOR_BLUE = 2;"),
    ("option", 'option java_package = "org.pangrova.contract";',
     'option java_package = "org.pangrova.contract.v2";'),
    ("declaration-order", "    string value = 1;\n    int32 count = 2;",
     "    int32 count = 2;\n    string value = 1;"),
)
for name, before, after in mutations:
    assert schema.count(before) == 1
    proto.write_text(schema.replace(before, after))
    require(run("--update"), 0)
    changed_raw, changed_semantic = raw.read_bytes(), semantic.read_bytes()
    assert meta_raw.read_bytes() == original_meta_raw and meta_semantic.read_bytes() == original_meta_semantic, name
    assert changed_raw != original_raw and changed_semantic != original_semantic, name

    # The two checks must each reject drift when the other representation is current.
    semantic.write_bytes(original_semantic)
    result = run()
    require(result, 1)
    assert "canonical-v2-side proto descriptor matches golden" in result.stdout, (name, result.stdout)
    assert "canonical-v2-side semantic descriptor drift" in result.stderr, (name, result.stderr)

    raw.write_bytes(original_raw)
    semantic.write_bytes(changed_semantic)
    result = run()
    require(result, 1)
    assert "canonical-v2-side semantic descriptor matches golden" in result.stdout, (name, result.stdout)
    assert "canonical-v2-side proto descriptor drift" in result.stderr, (name, result.stderr)
    print(f"OK: {name} independently rejected by both representations")

# Missing semantic manifest must fail without suppressing the original binary check.
proto.write_text(schema)
raw.write_bytes(original_raw)
semantic.unlink()
result = run()
require(result, 1)
assert "canonical-v2-side proto descriptor matches golden" in result.stdout
assert "semantic manifest missing: .pangrova/scripts/proto-descriptors/canonical-v2.semantic.txt" in result.stderr

# Independently reject drift in either Meta representation, without changing v2.
semantic.write_bytes(original_semantic)
meta_types = meta_root / "meta_types.proto"
original_meta_source = meta_types.read_text()
assert original_meta_source.count("optional uint32 nano = 2;") == 1
meta_types.write_text(original_meta_source.replace("optional uint32 nano = 2;", "optional uint32 nano = 12;"))
require(run("--update"), 0)
changed_meta_raw, changed_meta_semantic = meta_raw.read_bytes(), meta_semantic.read_bytes()
assert changed_meta_raw != original_meta_raw and changed_meta_semantic != original_meta_semantic
assert raw.read_bytes() == original_raw and semantic.read_bytes() == original_semantic
meta_semantic.write_bytes(original_meta_semantic)
result = run()
require(result, 1)
assert "canonical-meta-v1-side proto descriptor matches golden" in result.stdout
assert "canonical-meta-v1-side semantic descriptor drift" in result.stderr
meta_raw.write_bytes(original_meta_raw)
meta_semantic.write_bytes(changed_meta_semantic)
result = run()
require(result, 1)
assert "canonical-meta-v1-side semantic descriptor matches golden" in result.stdout
assert "canonical-meta-v1-side proto descriptor drift" in result.stderr
meta_types.write_text(original_meta_source)
meta_raw.write_bytes(original_meta_raw)
meta_semantic.write_bytes(original_meta_semantic)
require(run(), 0)
missing = meta_root.with_name("missing-v1")
meta_root.rename(missing)
result = run()
require(result, 1)
assert "canonical Meta proto dir missing" in result.stderr
assert "canonical-v2-side proto descriptor matches golden" in result.stdout
missing.rename(meta_root)
print("OK: Meta raw/semantic drift independently rejected, missing Meta source fails; v2 unchanged")

# A second schema owner is still rejected by the actual gate.
duplicate = root / "pangrova-velox/proto/pangrova/v2/fixture.proto"
duplicate.parent.mkdir(parents=True)
duplicate.write_text(schema)
result = run()
require(result, 1)
assert "Pangrova-owned boundary proto found" in result.stderr
print("OK: deterministic generation, missing manifest, single schema owner")

# A future typed descriptor metadata field must not silently disappear from
# the human-readable contract. Generate the test using the official builder.
version = re.search(r"<protobuf.version>([^<]+)</protobuf.version>",
                    (root / "pom.xml").read_text()).group(1)
repository = Path(os.environ.get("MAVEN_REPO_LOCAL", Path.home() / ".m2/repository"))
jar = repository / f"com/google/protobuf/protobuf-java/{version}/protobuf-java-{version}.jar"
generator = root / "FutureDescriptorMetadata.java"
generator.write_text("""
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.UnknownFieldSet;
import java.nio.file.Files;
import java.nio.file.Path;
class FutureDescriptorMetadata {
    public static void main(String[] args) throws Exception {
        var original = FileDescriptorSet.parseFrom(Files.readAllBytes(Path.of(args[0]))).toBuilder();
        var file = original.getFile(0).toBuilder();
        var metadata = UnknownFieldSet.newBuilder().addField(900,
                UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build();
        file.getOptionsBuilder().mergeUnknownFields(metadata);
        original.setFile(0, file);
        Files.write(Path.of(args[1]), original.build().toByteArray());
    }
}
""")
unknown = root / "future.descriptor"
subprocess.run(["java", "--class-path", str(jar), str(generator), str(raw), str(unknown)], check=True)
result = subprocess.run(["java", "--class-path", str(jar), str(scripts / "ProtoDescriptorManifest.java"),
                         str(unknown), str(root / "unknown.semantic.txt")], text=True, capture_output=True)
assert result.returncode != 0 and "Unrecognized descriptor metadata" in result.stderr, result.stderr
assert not (root / "unknown.semantic.txt").exists()
print("OK: unknown future descriptor metadata rejected by semantic decoder")
PY

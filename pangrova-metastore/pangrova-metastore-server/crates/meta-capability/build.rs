// The version-pinned canonical v2 descriptor and local generated constants
// are checked in under this crate. No Java sources or repository-root paths
// are read during the build.
use prost_build::Config;
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

const MANIFEST: &str = "contracts/sources.tsv";
const DESCRIPTOR: &str = "contracts/canonical-v2.descriptor";
const GENERATED: &str = "src/local_contract_generated.rs";
const SOURCE_PATHS: [&str; 3] = [
    "contracts/canonical-v2.descriptor",
    "contracts/sql-bindings.json",
    "contracts/execution-selection.json",
];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn require_local_build_contract(crate_dir: &Path) {
    let manifest = crate_dir.join(MANIFEST);
    println!("cargo:rerun-if-changed={}", manifest.display());
    println!(
        "cargo:rerun-if-changed={}",
        crate_dir.join(GENERATED).display()
    );
    let source = fs::read_to_string(&manifest)
        .expect("missing crate-local original capability source identities");
    let rows: Vec<_> = source.lines().collect();
    assert_eq!(
        rows.len(),
        SOURCE_PATHS.len() + 1,
        "original capability source identities are incomplete"
    );
    for (line, expected_path) in rows.iter().zip(SOURCE_PATHS) {
        let (expected_hash, path) = line
            .split_once('\t')
            .expect("invalid local capability source manifest");
        assert_eq!(
            path, expected_path,
            "unexpected crate-local capability source path"
        );
        assert!(
            !Path::new(path).is_absolute() && !path.split('/').any(|part| part == ".."),
            "capability contract manifest must only reference crate-local files"
        );
        let full = crate_dir.join(path);
        println!("cargo:rerun-if-changed={}", full.display());
        let actual = hex(&Sha256::digest(
            fs::read(&full).expect("original capability build resource missing"),
        ));
        assert_eq!(
            actual, expected_hash,
            "original capability build resource changed; regenerate exact local contract"
        );
    }
    let (expected_hash, path) = rows[SOURCE_PATHS.len()]
        .split_once('\t')
        .expect("invalid generated capability output manifest");
    assert_eq!(
        path, GENERATED,
        "unexpected generated capability output path"
    );
    let actual = hex(&Sha256::digest(
        fs::read(crate_dir.join(path)).expect("generated capability constants missing"),
    ));
    assert_eq!(
        actual, expected_hash,
        "generated capability constants changed; regenerate exact local contract"
    );
}

fn generate_original_v2() {
    let crate_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("Meta capability manifest root"));
    require_local_build_contract(&crate_dir);
    let descriptor = crate_dir.join(DESCRIPTOR);
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Meta capability generated output"));
    fs::copy(&descriptor, out.join("canonical-v2.descriptor"))
        .expect("copy verified local canonical descriptor");
    let mut config = Config::new();
    config.include_file("original_v2.rs");
    config.btree_map(["."]);
    // Keep large oneof payloads out of every sibling variant. These are exact
    // protobuf field paths, so the wire descriptor and field tags stay unchanged.
    const V2: &str = "pangrova.protocol.v2";
    for field in [
        "FunctionRewriteArgument.source.literal",
        "FileSplitDetail.read_unit.scan_partition",
        "FileSplitDetail.connector.system_table",
        "ExchangeInputBinding.transport.external",
        "RuntimeFilter.predicate.range",
        "WriteOutputBinding.binding.lance",
        "WriteOutputBinding.binding.connector",
        "WriteOutputBinding.binding.physical",
        "RelationDetailEnvelope.detail.training_read",
        "RelationDetailEnvelope.detail.retained_blob_read",
        "RelationDetailEnvelope.detail.generated_input_witness_read",
        "LanceRealtimeMergeRequest.operation.observe",
    ] {
        config.boxed(format!(".{V2}.{field}"));
    }
    config
        .file_descriptor_set_path(&descriptor)
        .skip_protoc_run()
        .compile_protos(&[] as &[PathBuf], &[] as &[PathBuf])
        .expect("generate original v2 Rust messages from local canonical descriptor");
}

fn main() {
    generate_original_v2();
}

// The one original Pangrova v2 descriptor remains the schema owner.
// Rust Meta codegen consumes it exactly as the existing Native provider;
// no duplicate proto files or runtime Java relay.
#[cfg(feature = "capability-ingress")]
use sha2::{Digest, Sha256};
#[cfg(any(feature = "rpc", feature = "capability-ingress"))]
use std::{env, path::PathBuf};
#[cfg(feature = "capability-ingress")]
use std::{fs, path::Path};

#[cfg(feature = "capability-ingress")]
const SOURCE_NAMES:[&str;5]=[
 ".pangrova/scripts/proto-descriptors/canonical-v2.descriptor",
 "pangrova-protocol/src/main/resources/function-contracts/sql-bindings.json",
 "pangrova-protocol/src/main/resources/function-contracts/execution-selection.json",
 "pangrova-protocol/src/main/java/org/pangrova/protocol/constants/BuiltInCapabilityIdentifiers.java",
 "pangrova-protocol/src/main/java/org/pangrova/protocol/capability/BuiltInCapabilityCatalog.java",
];
#[cfg(feature = "capability-ingress")]
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
#[cfg(feature = "capability-ingress")]
fn require_local_build_contract(root: &Path, crate_dir: &Path, manifest: &Path) {
    let source = fs::read_to_string(manifest)
        .expect("missing generated original capability source identities");
    let rows: Vec<_> = source.lines().collect();
    assert_eq!(
        rows.len(),
        SOURCE_NAMES.len() + 1,
        "original capability source identities are incomplete"
    );
    for (line, expected_path) in rows.iter().zip(SOURCE_NAMES) {
        let (expected_hash, path) = line
            .split_once('\t')
            .expect("invalid generated local capability source manifest");
        assert_eq!(
            path, expected_path,
            "unexpected original capability source path"
        );
        let full = root.join(path);
        println!("cargo:rerun-if-changed={}", full.display());
        let actual = hex(&Sha256::digest(
            fs::read(&full).expect("original capability build resource missing"),
        ));
        assert_eq!(
            actual, expected_hash,
            "original capability build resource changed; regenerate exact local contract"
        );
    }
    let (expected_hash, path) = rows[SOURCE_NAMES.len()]
        .split_once('\t')
        .expect("invalid generated capability output manifest");
    assert_eq!(
        path, "src/local_contract_generated.rs",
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
#[cfg(feature = "capability-ingress")]
fn generate_original_v2() {
    let crate_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("Meta protocol manifest root"));
    let root = crate_dir.join("../../../..");
    let manifest = crate_dir.join("local-contract-sources.tsv");
    println!("cargo:rerun-if-changed={}", manifest.display());
    println!(
        "cargo:rerun-if-changed={}",
        crate_dir.join("src/local_contract_generated.rs").display()
    );
    require_local_build_contract(&root, &crate_dir, &manifest);
    let descriptor = root.join(SOURCE_NAMES[0]);
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Meta protocol generated output"));
    fs::copy(&descriptor, out.join("canonical-v2.descriptor"))
        .expect("copy verified original canonical descriptor");
    let mut config = prost_build::Config::new();
    config.include_file("original_v2.rs");
    config.btree_map(["."]);
    config
        .file_descriptor_set_path(&descriptor)
        .skip_protoc_run()
        .compile_protos(&[] as &[PathBuf], &[] as &[PathBuf])
        .expect("generate original v2 Rust messages from canonical descriptor");
}

#[cfg(feature = "rpc")]
fn generate_meta_rpc() {
    let crate_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("Meta protocol manifest root"));
    let root = crate_dir.join("../../../../pangrova-protocol/src/main/proto");
    let dir = root.join("pangrova/protocol/meta/v1");
    let files = [
        dir.join("meta_types.proto"),
        dir.join("meta_service.proto"),
        dir.join("meta_peer.proto"),
    ];
    for path in &files {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Meta protocol generated output"));
    tonic_prost_build::configure()
        .codec_path("crate::rpc::canonical_codec::CanonicalCodec")
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path(out.join("meta-v1.descriptor"))
        .compile_protos(&files, &[root])
        .expect("generate sole canonical Meta v1 RPC");
}
fn main() {
    #[cfg(feature = "capability-ingress")]
    generate_original_v2();
    #[cfg(feature = "rpc")]
    generate_meta_rpc();
}

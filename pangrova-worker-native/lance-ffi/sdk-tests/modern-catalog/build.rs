// Native callback fixture links only in the explicitly requested existing
// proof target. The ordinary SDK graph has no C++ fixture dependency.
fn main() {
    // The shared Native sources select optional code only in the actual
    // owning modern SDK feature graph, not in the legacy production crate.
    println!("cargo:rustc-check-cfg=cfg(pangrova_sdk_semantic_output)");
    println!("cargo:rustc-check-cfg=cfg(pangrova_sdk_local_stage_output)");
    println!("cargo:rustc-check-cfg=cfg(pangrova_sdk_modern_storage)");
    #[cfg(feature = "native-read-abi")]
    generate_canonical_protocol();
    if std::env::var_os("CARGO_FEATURE_SNAPSHOT_READER").is_some() {
        println!("cargo:rustc-cfg=pangrova_sdk_semantic_output");
    }
    if std::env::var_os("CARGO_FEATURE_STAGED_WRITER").is_some() {
        println!("cargo:rustc-cfg=pangrova_sdk_local_stage_output");
    }
    println!("cargo:rerun-if-env-changed=PANGROVA_JOINED_OWNER_FIXTURE_LINK_ARGS");
    if std::env::var_os("CARGO_FEATURE_NATIVE_OWNER_FIXTURES").is_none() {
        return;
    }
    let path = std::env::var_os("PANGROVA_JOINED_OWNER_FIXTURE_LINK_ARGS")
        .expect("actual Native fixture link arguments");
    let arguments = std::fs::read_to_string(&path).expect("read actual Native fixture link arguments");
    println!("cargo:rerun-if-changed={}", std::path::Path::new(&path).display());
    for argument in arguments.lines().filter(|line| !line.is_empty()) {
        // Re-link if the original compiled archive or local library directory
        // changes, even when the argument file itself is byte-identical.
        let input = argument.strip_prefix("-L").unwrap_or(argument);
        if std::path::Path::new(input).is_absolute() {
            println!("cargo:rerun-if-changed={input}");
        }
        println!("cargo:rustc-link-arg={argument}");
    }
}

#[cfg(feature = "native-read-abi")]
fn generate_canonical_protocol() {
    println!("cargo:rustc-cfg=pangrova_sdk_modern_storage");
    // The one Pangrova descriptor is independently regenerated and checked
    // by the existing binary + semantic compiler gate before this SDK suite.
    // Prost's official descriptor input mode avoids a second proto mirror or
    // an independently selected compiler in the modern proof.
    let root = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("Cargo manifest root")).join("../../../..");
    let descriptor = root.join(".pangrova/scripts/proto-descriptors/canonical-v2.descriptor");
    println!("cargo:rerun-if-changed={}", descriptor.display());
    println!("cargo:rerun-if-changed={}", root.join("pangrova-protocol/src/main/proto").display());
    println!("cargo:rerun-if-changed={}", root.join("pangrova-protocol/src/main/proto-imports").display());
    let mut config = prost_build::Config::new();
    config.include_file("canonical.rs");
    config.btree_map(["."]);
    config.file_descriptor_set_path(descriptor).skip_protoc_run()
        .compile_protos(&[] as &[std::path::PathBuf], &[] as &[std::path::PathBuf])
        .expect("Generate Rust messages from the checked canonical Pangrova v2 descriptor");
}

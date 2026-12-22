// Consume the canonical descriptor once for the entire Native provider graph.
fn main() {
    let root = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("Cargo manifest root")).join("../..");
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

// Generate Meta v1 RPC bindings directly from the shared proto source
// directory. All *.proto files in pangrova/protocol/meta/v1 are discovered so
// schema splits require no build-script list maintenance.
#[cfg(feature = "rpc")]
use std::{env, fs, path::PathBuf};

#[cfg(feature = "rpc")]
fn generate_meta_rpc() {
    let crate_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("Meta protocol manifest root"));
    let root = crate_dir.join("../../../../pangrova-protocol/src/main/proto");
    let dir = root.join("pangrova/protocol/meta/v1");
    println!("cargo:rerun-if-changed={}", dir.display());
    let mut files: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap_or_else(|error| {
            panic!(
                "cannot read Meta v1 proto directory {}: {error}",
                dir.display()
            )
        })
        .map(|entry| entry.expect("invalid Meta v1 proto directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "proto"))
        .collect();
    files.sort();
    assert!(
        !files.is_empty(),
        "no Meta v1 proto files found in {}",
        dir.display()
    );
    for path in &files {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Meta protocol generated output"));
    tonic_prost_build::configure()
        .codec_path("crate::rpc::protobuf::BoundedProtobufCodec")
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path(out.join("meta-v1.descriptor"))
        .compile_protos(files.as_slice(), &[root])
        .expect("generate sole canonical Meta v1 RPC");
}

fn main() {
    #[cfg(feature = "rpc")]
    generate_meta_rpc();
}

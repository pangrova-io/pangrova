// This historical proof compiles the shared reader-output source.
// Declare its SDK-owner cfg vocabulary without enabling the modern marker.
fn main() {
    println!("cargo:rustc-check-cfg=cfg(pangrova_sdk_semantic_output)");
}

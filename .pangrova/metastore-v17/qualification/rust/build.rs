fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/r0_probe.proto");
    tonic_prost_build::configure().compile_protos(&["proto/r0_probe.proto"], &["proto"])?;
    Ok(())
}

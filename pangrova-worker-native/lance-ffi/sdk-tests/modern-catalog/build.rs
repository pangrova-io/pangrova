// Native callback fixture links only in the explicitly requested existing
// proof target. The ordinary SDK graph has no C++ fixture dependency.
fn main() {
    // The shared Native sources select optional code only in the actual
    // owning modern SDK feature graph, not in the legacy production crate.
    println!("cargo:rustc-check-cfg=cfg(pangrova_sdk_semantic_output)");
    println!("cargo:rustc-check-cfg=cfg(pangrova_sdk_local_stage_output)");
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

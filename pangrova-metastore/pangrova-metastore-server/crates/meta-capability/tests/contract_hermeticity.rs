//! Verify the capability contract crate is hermetic: every build input is
//! crate-local, listed in the manifest with a matching SHA-256, and the build
//! script never reaches into the surrounding repository or Java sources.
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn crate_dir() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

#[test]
fn manifest_lists_only_crate_local_files_with_matching_digests() {
    let dir = crate_dir();
    let manifest = fs::read_to_string(dir.join("contracts/sources.tsv"))
        .expect("crate-local contract manifest");
    let rows: Vec<_> = manifest.lines().collect();
    assert_eq!(rows.len(), 4);
    for expected in [
        "contracts/canonical-v2.descriptor",
        "contracts/sql-bindings.json",
        "contracts/execution-selection.json",
        "src/local_contract_generated.rs",
    ] {
        let row = rows
            .iter()
            .find(|row| row.ends_with(&format!("\t{expected}")))
            .unwrap_or_else(|| panic!("manifest missing {expected}"));
        let (expected_hash, path) = row.split_once('\t').expect("manifest row");
        assert_eq!(path, expected);
        assert!(!path.starts_with('/') && !path.contains(".."));
        let actual = hex(&Sha256::digest(
            fs::read(dir.join(path)).expect("crate-local artifact"),
        ));
        assert_eq!(actual, expected_hash, "digest mismatch for {path}");
    }
}

#[test]
fn build_script_reads_no_repository_java_or_monorepo_paths() {
    let build = fs::read_to_string(crate_dir().join("build.rs")).expect("build.rs");
    for forbidden in [
        "../../../..",
        ".pangrova",
        "pangrova-protocol",
        "BuiltInCapability",
        "generate_local_contract",
        "canonical_json",
    ] {
        assert!(
            !build.contains(forbidden),
            "capability contract build must not reference {forbidden}"
        );
    }
    let script = fs::read_to_string(crate_dir().join("scripts/generate_local_contract.py"))
        .expect("optional offline helper");
    assert!(
        script.contains("Optional offline regeneration helper"),
        "offline helper must be clearly marked optional"
    );
}

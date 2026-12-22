//! Original shared accepted source membership validation.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::canonical::pangrova::protocol::v2::{checksum::Algorithm, AcceptedSourceSnapshotRef};

pub(crate) const MAX_MANIFEST_BYTES: usize = 256 * 1024 * 1024;

pub(crate) fn validate(reference: &AcceptedSourceSnapshotRef, uri: &str, version: u64) -> Result<(), String> {
    validate_membership(reference, uri, version, reference.dataset_uri.starts_with("s3://"))
}

// Original ordinary stages accept only the exact normalized S3 or OSS dataset provider.
#[cfg(feature = "official-candidate")]
pub(crate) fn ordinary_provider(uri: &str)
        -> Result<crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider, String> {
    use crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider;
    let url = url::Url::parse(uri).map_err(|_| "Invalid original ordinary Dataset root")?;
    let provider = match url.scheme() {
        "s3" => Provider::S3,
        "oss" => Provider::Oss,
        _ => return Err("Original ordinary Dataset requires its exact remote provider".into()),
    };
    if url.host_str().is_none() || url.port().is_some() || !url.username().is_empty()
        || url.password().is_some() || url.query().is_some() || url.fragment().is_some()
        || uri.ends_with('/') || url.path().trim_start_matches('/').is_empty() {
        return Err("Invalid original ordinary Dataset root".into());
    }
    Ok(provider)
}

// Ordinary replacement is a schema-preserving transaction over its own
// versioned remote provider. Callers still bind prior version and custody.
#[cfg(feature = "official-candidate")]
pub(crate) fn ordinary_replacement_profile(
    provider: crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider,
    profile: i32,
) -> bool {
    use crate::canonical::pangrova::protocol::v2::{
        exact_object_revision_ref::Provider, LanceDatasetSchemaProfile,
    };
    matches!(provider, Provider::S3 | Provider::Oss)
        && profile == LanceDatasetSchemaProfile::Standard as i32
}

// The original Native ordinary exact provider owner is independent of the
// selected retained S3 reader. Preserve the latter's admission above.
#[cfg(feature = "official-candidate")]
pub(crate) fn validate_joined_ordinary(reference: &AcceptedSourceSnapshotRef, uri: &str, version: u64,
        provider: crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider)
        -> Result<(), String> {
    use crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider;
    let matches_provider = match provider {
        Provider::S3 => uri.starts_with("s3://"),
        Provider::Oss => uri.starts_with("oss://"),
        _ => false,
    };
    if !matches_provider || reference.exact_revision_scope_sha256.len() != 32 {
        return Err("Original joined metadata requires immutable scope".into());
    }
    validate_membership(reference, uri, version, true)
}

fn validate_membership(reference: &AcceptedSourceSnapshotRef, uri: &str, version: u64,
        provider_allowed: bool) -> Result<(), String> {
    if reference.dataset_uri != uri || reference.version != version || version == 0
        || reference.table_id.is_empty() || reference.table_generation == 0 || reference.tenant_id.is_empty()
        || reference.catalog.is_none() || reference.accepted_origin_catalog_revision == 0
        || reference.catalog.as_ref().is_some_and(|catalog| reference.accepted_origin_catalog_revision > catalog.catalog_revision)
        || (!reference.exact_revision_scope_sha256.is_empty()
            && (!provider_allowed || reference.exact_revision_scope_sha256.len() != 32))
        || reference.size_bytes == 0 || reference.size_bytes > MAX_MANIFEST_BYTES as u64
        || !matches!(reference.naming_scheme.as_str(), "V1" | "V2")
        || reference.membership_id.len() != 64
        || !reference.membership_id.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        || !reference.manifest_relative_path.starts_with("_pangrova/prepared/")
        || reference.manifest_relative_path != format!("_pangrova/prepared/{}.manifest", reference.membership_id)
        || [&reference.manifest_sha256, &reference.physical_schema_sha256].iter().any(|value| {
            !value.as_ref().is_some_and(|checksum| checksum.algorithm == Algorithm::Sha256 as i32 && checksum.digest.len() == 32)
        })
    {
        return Err("Managed Dataset requires its exact accepted manifest membership".into());
    }
    Ok(())
}

// The official retained-read cohort shares one exact root-local original
// object shape. Provider I/O and task admission are deliberately separate.
#[cfg(feature = "official-candidate")]
pub(crate) struct OriginalManagedObject {
    pub(crate) path: object_store::path::Path,
    pub(crate) version: String,
    pub(crate) bytes: u64,
    pub(crate) sha256: [u8; 32],
}

#[cfg(feature = "official-candidate")]
pub(crate) fn exact_digest32(
    value: Option<&crate::canonical::pangrova::protocol::v2::Checksum>,
) -> Result<[u8; 32], String> {
    let checksum = value.ok_or("Original managed receipt lacks its SHA-256")?;
    if checksum.algorithm != Algorithm::Sha256 as i32 {
        return Err("Original managed receipt requires SHA-256".into());
    }
    checksum.digest.as_slice().try_into()
        .map_err(|_| "Original managed receipt digest length differs".into())
}

#[cfg(feature = "official-candidate")]
pub(crate) fn exact_managed_root(
    accepted: &AcceptedSourceSnapshotRef,
) -> Result<object_store::path::Path, String> {
    use object_store::ObjectStoreScheme;
    validate(accepted, &accepted.dataset_uri, accepted.version)?;
    if accepted.exact_revision_scope_sha256.len() != 32 {
        return Err("Selected read requires its original immutable S3 scope".into());
    }
    let url = url::Url::parse(&accepted.dataset_uri).map_err(|error| error.to_string())?;
    if url.scheme() != "s3" || url.host_str().is_none() || url.port().is_some()
        || !url.username().is_empty() || url.password().is_some() || url.query().is_some()
        || url.fragment().is_some() || accepted.dataset_uri.ends_with('/')
    {
        return Err("Selected partition requires its original root-local S3 namespace".into());
    }
    let (_, root) = ObjectStoreScheme::parse(&url).map_err(|error| error.to_string())?;
    if root.as_ref().is_empty() {
        return Err("Selected partition lacks its original dataset root".into());
    }
    Ok(root)
}

#[cfg(feature = "official-candidate")]
pub(crate) fn exact_managed_oss_root(
    accepted: &AcceptedSourceSnapshotRef,
) -> Result<object_store::path::Path, String> {
    use crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider;
    validate_joined_ordinary(accepted, &accepted.dataset_uri, accepted.version, Provider::Oss)?;
    exact_oss_root(&accepted.dataset_uri)
}

#[cfg(feature = "official-candidate")]
pub(crate) fn exact_oss_root(dataset_uri: &str) -> Result<object_store::path::Path, String> {
    let url = url::Url::parse(dataset_uri).map_err(|error| error.to_string())?;
    if url.scheme() != "oss" || url.host_str().is_none() || url.port().is_some()
        || !url.username().is_empty() || url.password().is_some() || url.query().is_some()
        || url.fragment().is_some() || url.as_str() != dataset_uri || dataset_uri.contains('%') || dataset_uri.ends_with('/') {
        return Err("Selected OSS partition requires its original root-local namespace".into());
    }
    let key = url.path().strip_prefix('/').ok_or("Original OSS Dataset root lacks a key")?;
    let root = object_store::path::Path::parse(key).map_err(|error| error.to_string())?;
    if root.as_ref().is_empty() || root.as_ref() != key {
        return Err("Selected OSS Dataset root is not canonical".into());
    }
    Ok(root)
}

#[cfg(feature = "official-candidate")]
pub(crate) fn original_managed_object(
    root: &object_store::path::Path, scope: &[u8],
    receipt: &crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt,
) -> Result<OriginalManagedObject, String> {
    use crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider;
    original_managed_object_for(root, scope, receipt, Provider::S3)
}

#[cfg(feature = "official-candidate")]
pub(crate) fn original_managed_object_for(
    root: &object_store::path::Path, scope: &[u8],
    receipt: &crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt,
    provider: crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider,
) -> Result<OriginalManagedObject, String> {
    use object_store::path::Path;
    // Same canonical source-relative key vocabulary as AcceptedSourceSnapshot.
    let value = &receipt.relative_path;
    if value.is_empty() || value.len() > 2048
        || value.split('/').any(|part| part.is_empty() || part == "." || part == "..")
        || !value.bytes().all(|byte| byte.is_ascii_alphanumeric()
            || matches!(byte, b'/' | b'-' | b'_' | b'.' | b'='))
    {
        return Err("Selected receipt requires a canonical relative object key".into());
    }
    let relative = Path::parse(value).map_err(|error| error.to_string())?;
    let path = Path::from_iter(root.parts().chain(relative.parts()));
    let revision = receipt.revision.as_ref().ok_or("Selected receipt lacks its original provider version")?;
    if scope.len() != 32 || revision.provider != provider as i32
        || revision.scope_sha256.as_slice() != scope || revision.object_key != path.as_ref()
        || !crate::ffi::source_version::valid_version(&revision.version_id)
        || revision.version_id.contains(' ')
    {
        return Err("Selected receipt differs from its original exact managed namespace".into());
    }
    let bytes = revision.size_bytes.ok_or("Selected receipt lacks its immutable byte extent")?;
    if bytes > i64::MAX as u64 {
        return Err("Selected receipt has an invalid byte extent".into());
    }
    Ok(OriginalManagedObject { path, version: revision.version_id.clone(), bytes,
        sha256: exact_digest32(receipt.content_sha256.as_ref())? })
}

#[cfg(feature = "official-candidate")]
pub(crate) struct OriginalOrdinaryObject {
    pub(crate) path: object_store::path::Path,
    pub(crate) version: String,
    pub(crate) size: u64,
    pub(crate) digest: [u8; 32],
}

// The original physical receipt vocabulary is shared by the Native joined
// metadata producer. Its governing owner remains a separate caller contract.
#[cfg(feature = "official-candidate")]
pub(crate) fn original_ordinary_object(root: &object_store::path::Path, scope: &[u8],
        provider: crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider,
        receipt: &crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt)
        -> Result<OriginalOrdinaryObject, String> {
    let path = receipt.relative_path.as_str();
    if path.is_empty() || path.len() > 2048
        || path.split('/').any(|part| part.is_empty() || part == "." || part == "..")
        || !path.bytes().all(|byte| byte.is_ascii_alphanumeric()
            || matches!(byte, b'/' | b'-' | b'_' | b'.' | b'=')) {
        return Err("Original receipt requires a canonical object key".into());
    }
    let relative = object_store::path::Path::parse(path).map_err(|error| error.to_string())?;
    let path = object_store::path::Path::from_iter(root.parts().chain(relative.parts()));
    let revision = receipt.revision.as_ref().ok_or("Missing original immutable object revision")?;
    let size = revision.size_bytes.ok_or("Missing original immutable byte extent")?;
    if revision.provider != provider as i32 || revision.scope_sha256 != scope
        || revision.object_key != path.as_ref() || size == 0
        || !crate::ffi::source_version::valid_version(&revision.version_id) {
        return Err("Original ordinary receipt differs from its exact managed source route".into());
    }
    Ok(OriginalOrdinaryObject { path, version: revision.version_id.clone(), size,
        digest: exact_digest32(receipt.content_sha256.as_ref())? })
}

#[cfg(feature = "official-candidate")]
pub(crate) fn require_original_manifest(
    accepted: &AcceptedSourceSnapshotRef,
    receipt: &crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt,
    object: &OriginalManagedObject,
) -> Result<(), String> {
    if receipt.relative_path != accepted.manifest_relative_path
        || object.bytes != accepted.size_bytes
        || object.sha256 != exact_digest32(accepted.manifest_sha256.as_ref())?
    {
        return Err("Selected manifest differs from its original accepted receipt".into());
    }
    Ok(())
}

pub(crate) fn remaining_commit_time(deadline_epoch_ms: u64) -> Result<Duration, String> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("invalid system clock: {error}"))?
        .as_millis();
    let remaining = u128::from(deadline_epoch_ms)
        .checked_sub(now)
        .filter(|value| *value > 0)
        .ok_or_else(|| "Lance publication deadline expired".to_owned())?;
    Ok(Duration::from_millis(u64::try_from(remaining).map_err(
        |_| "Lance publication deadline exceeds supported range",
    )?))
}

#[cfg(feature = "official-candidate")]
use sha2::{Digest, Sha256};

#[cfg(feature = "official-candidate")]
fn framed_lance_object_digest(digest: &mut Sha256, value: &[u8]) {
    // The caller bounds every field to well below the original u32 framing limit.
    digest.update((value.len() as u32).to_be_bytes());
    digest.update(value);
}

// Same bounded, unsigned ASCII/UTF-8 ordered receipt framing as the original
// catalog object membership commitment. Computes exactly the supplied ordered
// set, never itself grants membership or substitutes for the original seal.
#[cfg(feature = "official-candidate")]
pub(crate) fn lance_object_membership_digest(root_uri: &str, scope: &[u8], objects: &[crate::canonical::pangrova::protocol::v2::LanceReadObjectReceipt]) -> std::result::Result<[u8; 32], String> {
    let mut digest = Sha256::new();
    framed_lance_object_digest(&mut digest, b"pangrova-catalog-object-members-v1");
    let namespace = scope.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    framed_lance_object_digest(&mut digest, namespace.as_bytes());
    framed_lance_object_digest(&mut digest, root_uri.as_bytes());
    for receipt in objects {
        let revision = receipt.revision.as_ref().ok_or("Original object lacks its revision")?;
        let uri = format!("{root_uri}/{}", receipt.relative_path);
        framed_lance_object_digest(&mut digest, uri.as_bytes());
        framed_lance_object_digest(&mut digest, revision.version_id.as_bytes());
        digest.update(revision.size_bytes.ok_or("Original object lacks its extent")?.to_be_bytes());
        digest.update(exact_digest32(receipt.content_sha256.as_ref())?);
    }
    Ok(digest.finalize().into())
}

#[cfg(all(test, feature = "official-candidate"))]
mod ordinary_replacement_tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{
        exact_object_revision_ref::Provider, LanceDatasetSchemaProfile,
    };

    #[test]
    fn replacement_only_has_the_versioned_remote_standard_schema_profile() {
        let standard = LanceDatasetSchemaProfile::Standard as i32;
        for provider in [Provider::S3, Provider::Oss] {
            assert!(ordinary_replacement_profile(provider, standard));
            assert!(!ordinary_replacement_profile(
                provider, LanceDatasetSchemaProfile::OrdinaryVector as i32,
            ));
            assert!(!ordinary_replacement_profile(
                provider, LanceDatasetSchemaProfile::RealtimeEvent as i32,
            ));
        }
        assert!(ordinary_provider("file:///warehouse/table").is_err());
    }
}

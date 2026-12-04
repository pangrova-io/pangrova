//! Original shared accepted source membership validation.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::canonical::pangrova::protocol::v2::{checksum::Algorithm, AcceptedSourceSnapshotRef};

pub(crate) const MAX_MANIFEST_BYTES: usize = 256 * 1024 * 1024;

pub(crate) fn validate(reference: &AcceptedSourceSnapshotRef, uri: &str, version: u64) -> Result<(), String> {
    if reference.dataset_uri != uri || reference.version != version || version == 0
        || reference.table_id.is_empty() || reference.table_generation == 0 || reference.tenant_id.is_empty()
        || reference.catalog.is_none() || reference.accepted_origin_catalog_revision == 0
        || reference.catalog.as_ref().is_some_and(|catalog| reference.accepted_origin_catalog_revision > catalog.catalog_revision)
        || (!reference.exact_revision_scope_sha256.is_empty()
            && (!reference.dataset_uri.starts_with("s3://") || reference.exact_revision_scope_sha256.len() != 32))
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

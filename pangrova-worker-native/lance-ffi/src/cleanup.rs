//! Deletes only an exact bounded authority reservation; never discovers storage objects.
use object_store::{aws::AmazonS3, path::Path, GetOptions, ObjectStore};
use prost::Message;
use sha2::{Digest, Sha256};
use crate::canonical::pangrova::protocol::v2 as wire;
use crate::StorageContext;

pub(crate) async fn cleanup(storage: &StorageContext, request: wire::CleanupSourceObjectsRequest)
        -> Result<wire::CleanupSourceObjectsResult, String> {
    if request.encoded_len() > 8 * 1024 * 1024 || request.objects.is_empty() || request.objects.len() > 512
        || request.execution_id.is_empty() || request.control_epoch == 0
        || request.cleanup_id.len() != 32 || request.commit_fingerprint.len() != 64
        || !request.cleanup_id.bytes().chain(request.commit_fingerprint.bytes())
            .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value)) {
        return Err("Incomplete authoritative cleanup reservation".into());
    }
    if !request.exact_revision_scope_sha256.is_empty() || !request.exact_revisions.is_empty()
        || request.exact_receipt_sha256.is_some() {
        return Err("Typed winner cleanup must use the shared filesystem exact reclaim route".into());
    }
    let owner = request.execution_owner.as_ref().ok_or("Missing cleanup owner")?;
    if owner.owner_id.is_empty() || owner.owner_incarnation.is_empty() || owner.fencing_token == 0 {
        return Err("Incomplete cleanup execution owner".into());
    }
    let security = request.security.as_ref().ok_or("Missing cleanup security")?;
    let catalog = request.catalog.as_ref().ok_or("Missing cleanup catalog")?;
    if security.tenant_id.is_empty() || security.principal.is_empty() { return Err("Missing cleanup identity".into()); }
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_uri(&request.dataset_uri, Some(&security.tenant_id))?;
    let mut digest = Sha256::new();
    let mut previous = "";
    for object in &request.objects {
        if object.relative_path.as_str() <= previous { return Err("Cleanup objects are unordered".into()); }
        crate::preparation::proof(object, &mut digest)?;
        previous = &object.relative_path;
    }
    let expected = request.objects_sha256.as_ref().ok_or("Missing cleanup SHA-256")?;
    if expected.algorithm != wire::checksum::Algorithm::Sha256 as i32 || expected.digest != digest.finalize().to_vec() {
        return Err("Cleanup object proof differs from the authority reservation".into());
    }
    if request.objects.iter().any(|object| object.s3_version_id.is_empty()) {
        return Err("Object cleanup lacks a write-time storage generation".into());
    }
    let (store, base) = storage.versioned_s3(&request.dataset_uri, &security.tenant_id)?;
    for object in &request.objects {
        let path = crate::object_path(&base, &object.relative_path)?;
        if version_exists(&store, &path, object).await? {
            store.delete_version(&path, &object.s3_version_id).await.map_err(|e| format!("Exact S3 DELETE: {e}"))?;
            if version_exists(&store, &path, object).await? {
                return Err("The original S3 version remains after deletion".into());
            }
        }
    }
    Ok(wire::CleanupSourceObjectsResult { cleanup_id: request.cleanup_id,
        objects_sha256: request.objects_sha256, deleted_count: request.objects.len() as u32, sdk_joined: true,
        exact_receipt_sha256: None, exact_absences: Vec::new(),
        exact_absence_sha256: None })
}

async fn version_exists(store: &AmazonS3, path: &Path, object: &wire::PreparedSourceObject) -> Result<bool, String> {
    let options = GetOptions { head: true, version: Some(object.s3_version_id.clone()), ..Default::default() };
    match store.get_opts(path, options).await {
        Ok(response) if response.meta.version.as_deref() == Some(object.s3_version_id.as_str())
            && response.meta.size as u64 == object.size_bytes => Ok(true),
        Ok(_) => Err("Exact S3 HEAD differs from the winning version and size".into()),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(format!("Exact S3 HEAD unconfirmed: {error}")),
    }
}

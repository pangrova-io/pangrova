//! Shared official SDK S3 route resolution and explicit one-attempt HTTP
//! client policy. The caller supplies the already configured scoped SDK;
//! this module neither creates a provider nor changes its authority.
use object_store::aws::{AmazonS3, AwsCredential};
use object_store::path::Path;
use object_store::signer::Signer;
use reqwest::{Client, Method};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use url::Url;

pub(crate) fn require_version(version: &str) -> Result<(), String> {
    if version.trim().is_empty()
        || version == "null"
        || version.len() > 1024
        || version.chars().any(char::is_control)
    {
        return Err("Invalid exact object version".into());
    }
    Ok(())
}

pub(crate) async fn route(
    store: &AmazonS3, path: &Path, version: &str,
) -> Result<(Url, Arc<AwsCredential>), String> {
    require_version(version)?;
    let credential = store
        .credentials()
        .get_credential()
        .await
        .map_err(|_| "Cannot resolve scoped object credential")?;
    let mut url = store
        .signed_url(Method::GET, path, Duration::from_secs(60))
        .await
        .map_err(|_| "Cannot resolve scoped object route")?;
    url.set_query(None);
    url.query_pairs_mut().append_pair("versionId", version);
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("Invalid scoped object transport origin".into());
    }
    Ok((url, credential))
}

pub(crate) fn client(url: &Url) -> Result<Client, String> {
    Client::builder()
        .https_only(url.scheme() == "https")
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| "Cannot initialize scoped exact object transport".into())
}

// Same canonical filesystem route as ObjectLocation.revisionScopeSha256.
// This is a scope identity, not a credential or a physical retention grant.
pub(crate) fn require_s3_scope(
    profile: &str,
    root_uri: &str,
    endpoint: &str,
    region: &str,
    path_style: &str,
    scope: &[u8],
) -> Result<(), String> {
    if scope.len() != 32 || !root_uri.starts_with("s3://") || root_uri.contains('%') {
        return Err("Invalid exact managed source storage scope".into());
    }
    let (bucket, path) = root_uri
        .trim_start_matches("s3://")
        .split_once('/')
        .ok_or("Managed source scope requires a canonical bucket and key")?;
    let prefix = path.trim_end_matches('/');
    if bucket.is_empty()
        || prefix.is_empty()
        || path.contains("//")
        || !bucket.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-')
        })
    {
        return Err("Invalid managed source scope route".into());
    }
    let mut digest = Sha256::new();
    for value in [
        "pangrova-object-route-v1",
        profile,
        "S3",
        bucket,
        prefix,
        endpoint,
        region,
        prefix,
        path_style,
        "",
        "",
    ] {
        let length = u32::try_from(value.len()).map_err(|_| "Source route field exceeds u32")?;
        digest.update(length.to_be_bytes());
        digest.update(value.as_bytes());
    }
    if digest.finalize().as_slice() != scope {
        return Err(
            "Managed source original scope differs from actual Native storage route".into(),
        );
    }
    Ok(())
}

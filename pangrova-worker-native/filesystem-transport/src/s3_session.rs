//! Official S3 provider session for a single admitted storage authority.
//! The canonical caller supplies its exact warehouse and explicit SDK
//! options. All methods preserve that scope and share the same one-attempt
//! client across artifact reads, writes and cleanup.
use std::{collections::HashMap, sync::{Arc, Mutex, atomic::AtomicBool}};
use object_store::{aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut},
    client::HttpClient, path::Path, ObjectStore, ObjectStoreScheme, PutMode, PutOptions, RetryConfig};
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;
use crate::{ExactVersionReader, MAX_RANGE_BYTES, payload::OwnedPayload};

const MAX_PUT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct S3Session {
    warehouse: String,
    options: HashMap<String, String>,
    active: Arc<Mutex<Option<(AmazonS3, HttpClient)>>>,
    runtime: Arc<Runtime>,
}

impl S3Session {
    pub fn new(warehouse: String, options: HashMap<String, String>, runtime: Arc<Runtime>)
            -> Result<Self, String> {
        if !warehouse.starts_with("s3://") {
            return Err("Shared S3 session requires a bound S3 warehouse".into());
        }
        location(&warehouse)?;
        for option in ["aws_endpoint", "aws_region", "aws_access_key_id", "aws_secret_access_key"] {
            if options.get(option).is_none_or(|value| value.trim().is_empty()) {
                return Err("Shared S3 session requires explicit scoped transport settings".into());
            }
        }
        Ok(Self { warehouse, options, active: Arc::new(Mutex::new(None)), runtime })
    }

    pub fn transport(&self, uri: &str) -> Result<(AmazonS3, HttpClient, Path), String> {
        let (kind, path) = location(uri)?;
        let (root_kind, root) = location(&self.warehouse)?;
        if kind != root_kind || path == root || !path.starts_with(&root) {
            return Err("Object URI escapes its catalog-scoped storage authority".into());
        }
        let uri = url::Url::parse(uri).map_err(|_| "Invalid versioned S3 object URI")?;
        if uri.scheme() != "s3" { return Err("Storage generations require the bound S3 backend".into()); }
        let (_, path) = ObjectStoreScheme::parse(&uri).map_err(|_| "Invalid scoped S3 object path")?;
        let mut active = self.active.lock().unwrap_or_else(|failure| failure.into_inner());
        if active.is_none() {
            let mut builder = AmazonS3Builder::new()
                .with_client_options(crate::s3_client_options()?)
                .with_bucket_name(uri.host_str().ok_or("Missing versioned S3 bucket")?);
            for (key, value) in &self.options {
                builder = builder.with_config(key.parse().map_err(|_| "Invalid Worker S3 option")?, value);
            }
            let store = builder.with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_retry(RetryConfig { max_retries: 0, ..Default::default() })
                .build().map_err(|error| error.to_string())?;
            let endpoint = self.options.get("aws_endpoint").ok_or("Missing exact S3 endpoint")?;
            let origin = url::Url::parse(endpoint).map_err(|_| "Invalid scoped S3 endpoint")?;
            let client = HttpClient::new(crate::s3_http_client(&origin)?);
            *active = Some((store, client));
        }
        let (store, client) = active.as_ref().ok_or("Scoped S3 client initialization failed")?;
        Ok((store.clone(), client.clone(), path))
    }

    pub(crate) fn runtime(&self) -> Arc<Runtime> { self.runtime.clone() }

    pub async fn open_exact_version_reader(&self, uri: &str, version: &str, size: u64)
            -> Result<ExactVersionReader, String> {
        let (store, client, path) = self.transport(uri)?;
        let region = self.options.get("aws_region").ok_or("Missing exact object region")?;
        let tls = self.options.get("aws_allow_http").map(String::as_str) == Some("false");
        ExactVersionReader::in_session(&store, &client, &path, region, version, size, tls).await
    }

    pub fn put_versioned(&self, uri: &str, expected_sha256: &[u8], owned: OwnedPayload)
            -> Result<Vec<u8>, String> {
        if owned.as_ref().len() > MAX_PUT_BYTES
            || Sha256::digest(owned.as_ref()).as_slice() != expected_sha256 {
            return Err("Artifact create requires a bounded exact S3 payload".into());
        }
        self.runtime.block_on(self.create_versioned_body(uri, owned.into_bytes()))
    }

    // The original managed source owner may retain the actual Native payload
    // release evidence separately from the authoritative version. A successful
    // provider acknowledgement cannot be replaced by a resource-drain guess.
    // This is the same existing one-attempt conditional S3 create, not an
    // admission, alternate resolver or additional physical write route.
    pub fn put_versioned_tracked(&self, uri: &str, expected_sha256: &[u8], owned: OwnedPayload)
        -> Result<(Result<Vec<u8>, String>, Arc<AtomicBool>), String> {
        if owned.as_ref().len() > MAX_PUT_BYTES
            || Sha256::digest(owned.as_ref()).as_slice() != expected_sha256 {
            return Err("Scoped create requires a bounded exact S3 payload".into());
        }
        let (bytes, released) = owned.into_tracked_bytes();
        let returned = self.runtime.block_on(self.create_versioned_body(uri, bytes));
        Ok((returned, released))
    }

    async fn create_versioned_body(&self, uri: &str, bytes: bytes::Bytes) -> Result<Vec<u8>, String> {
        let (store, _, path) = self.transport(uri)?;
        let result = store.put_opts(&path, bytes.into(), PutOptions::from(PutMode::Create)).await
            .map_err(|_| "Immutable artifact create was not acknowledged".to_owned())?;
        result.version.filter(|value| crate::exact_s3_transport::require_version(value).is_ok())
            .map(String::into_bytes)
            .ok_or_else(|| "Immutable artifact create returned no authoritative version".to_owned())
    }

    pub fn read_version_range(&self, uri: &str, version: &str, object_size: u64,
            offset: u64, length: u64) -> Result<Vec<u8>, String> {
        let count = usize::try_from(length).map_err(|_| "Artifact range overflow".to_owned())?;
        if count == 0 || count > MAX_RANGE_BYTES || offset > object_size || length > object_size - offset {
            return Err("Invalid exact versioned artifact range".into());
        }
        self.runtime.block_on(async {
            let reader = self.open_exact_version_reader(uri, version, object_size).await?;
            let mut bytes = vec![0; count];
            reader.read(offset, &mut bytes).await?;
            Ok(bytes)
        })
    }
}

pub fn location(uri: &str) -> Result<(String, std::path::PathBuf), String> {
    if uri.is_empty()
        || uri.len() > 8192
        || uri.contains(['\\', '?', '#'])
        || !(uri.starts_with('/') || uri.starts_with("file:/") || uri.starts_with("s3://") || uri.starts_with("oss://"))
    {
        return Err("Storage location is not a supported normalized absolute URI".into());
    }
    let decoded = percent_encoding::percent_decode_str(uri)
        .decode_utf8()
        .map_err(|_| "Storage location has invalid UTF-8 encoding")?;
    let lower = uri.to_ascii_lowercase();
    if ["%2f", "%5c", "%00", "%25"]
        .iter()
        .any(|value| lower.contains(value))
    {
        return Err("Storage location contains encoded separators".into());
    }
    let path = decoded.as_ref();
    if path
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err("Storage location contains traversal segments".into());
    }
    if uri.starts_with('/') {
        return Ok(("file".into(), std::path::PathBuf::from(path)));
    }
    let parsed = url::Url::parse(uri).map_err(|_| "Malformed storage URI")?;
    if parsed.scheme() == "file" {
        if parsed.host_str().is_some() {
            return Err("File URI has a remote authority".into());
        }
        return Ok((
            "file".into(),
            parsed
                .to_file_path()
                .map_err(|_| "File URI is not absolute")?,
        ));
    }
    let bucket = parsed.host_str().ok_or("Object storage URI requires a bucket")?;
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.port().is_some() {
        return Err("Object storage URI has invalid authority".into());
    }
    let scheme = parsed.scheme();
    if scheme != "s3" && scheme != "oss" {
        return Err("Object storage URI has an unsupported scheme".into());
    }
    Ok((
        format!("{scheme}://{bucket}"),
        std::path::PathBuf::from(
            percent_encoding::percent_decode_str(parsed.path())
                .decode_utf8()
                .map_err(|_| "Object storage path has invalid UTF-8")?
                .as_ref(),
        ),
    ))
}

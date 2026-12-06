//! Decodes the canonical Worker-local ObjectStoreExecutionBinding, never ambient credentials.
use lance_io::object_store::ObjectStoreParams;
use prost::Message;
use std::collections::HashMap;
#[cfg(pangrova_sdk_modern_storage)]
use std::sync::{Arc, Mutex};
#[cfg(pangrova_sdk_modern_storage)]
use lance_io::object_store::{ObjectStoreRegistry, storage_options::StorageOptionsAccessor};
#[cfg(pangrova_sdk_modern_storage)]
use object_store::{aws::AmazonS3, client::HttpClient};

use crate::canonical::pangrova::protocol::v2::{
    CatalogExecutionBinding, ObjectStoreExecutionBinding as Binding,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublishedFormat { Iceberg, Paimon }

impl PublishedFormat {
    pub(crate) fn connector(self) -> &'static str {
        match self { Self::Iceberg => "iceberg", Self::Paimon => "paimon" }
    }

    fn revision_profile(self) -> &'static str {
        match self { Self::Iceberg => "iceberg-warehouse", Self::Paimon => "paimon-retained-source-v1" }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AtomicCommitStore {
    Local,
    S3ConditionalPut,
}

impl AtomicCommitStore {
    pub(crate) fn for_uri(uri: &str) -> Result<Self, String> {
        if !uri.contains("://") || uri.starts_with("file://") {
            return Ok(Self::Local);
        }
        if uri.starts_with("s3://") || uri.starts_with("oss://") {
            return Ok(Self::S3ConditionalPut);
        }
        Err(format!(
            "Lance atomic manifest commit is not configured for URI scheme: {uri}"
        ))
    }

    #[cfg(not(pangrova_sdk_modern_storage))]
    pub(crate) fn store_params(self) -> ObjectStoreParams {
        let mut params = ObjectStoreParams::default();
        if self == Self::S3ConditionalPut {
            params.storage_options = Some(HashMap::from([(
                "aws_conditional_put".to_owned(),
                "etag".to_owned(),
            )]));
        }
        params
    }
}

#[derive(Clone)]
pub(crate) struct StorageContext {
    catalog: CatalogExecutionBinding,
    warehouse: String,
    tenant: String,
    options: HashMap<String, String>,
    // The same decoded immutable owner survives each scoped call. No
    // shared provider client across catalog deployments/tenants/tasks.
    #[cfg(pangrova_sdk_modern_storage)]
    registry: Arc<ObjectStoreRegistry>,
    #[cfg(pangrova_sdk_modern_storage)]
    artifact_client: Arc<Mutex<Option<(AmazonS3, HttpClient)>>>,
    #[cfg(pangrova_sdk_modern_storage)]
    runtime: Arc<tokio::runtime::Runtime>,
}

impl StorageContext {
    #[cfg(test)]
    pub(crate) fn test_local(uri: &str) -> Self {
        let warehouse = std::path::Path::new(uri)
            .parent()
            .unwrap()
            .to_string_lossy()
            .to_string();
        Self {
            catalog: CatalogExecutionBinding::default(),
            warehouse,
            tenant: "tenant".into(),
            options: HashMap::new(),
            #[cfg(pangrova_sdk_modern_storage)]
            registry: Arc::new(ObjectStoreRegistry::default()),
            #[cfg(pangrova_sdk_modern_storage)]
            artifact_client: Arc::new(Mutex::new(None)),
            #[cfg(pangrova_sdk_modern_storage)]
            runtime: crate::modern_read_ffi::runtime().expect("local test runtime"),
        }
    }
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.is_empty() || bytes.len() > 64 * 1024 {
            return Err("Worker-local storage binding violates its 64 KiB limit".into());
        }
        let binding =
            Binding::decode(bytes).map_err(|_| "Malformed Worker-local storage binding")?;
        if binding.catalog.is_none() || binding.tenant_id.trim().is_empty() {
            return Err("Worker-local storage binding requires catalog and tenant".into());
        }
        // A typed binding must match its warehouse scheme. OSS bindings are mapped
        // to the same aws_* options since OSS is S3-compatible at the API level.
        normalized(&binding.warehouse_uri)?;
        let mut options = HashMap::new();
        if binding.warehouse_uri.starts_with("s3://") {
            let s3 = binding
                .s3
                .ok_or("S3 requires explicit catalog-scoped storage settings")?;
            let scheme = if s3.tls_enabled {
                "https://"
            } else {
                "http://"
            };
            if !s3.endpoint.starts_with(scheme)
                || s3.endpoint.len() <= scheme.len()
                || s3.endpoint.contains(['@', '?', '#'])
                || s3.region.trim().is_empty()
                || s3.access_key.trim().is_empty()
                || s3.secret_key.trim().is_empty()
            {
                return Err(
                    "S3 endpoint/TLS/region/credentials are incomplete or inconsistent".into(),
                );
            }
            options.extend([
                ("aws_endpoint".into(), s3.endpoint),
                ("aws_region".into(), s3.region),
                ("aws_access_key_id".into(), s3.access_key),
                ("aws_secret_access_key".into(), s3.secret_key),
                ("aws_allow_http".into(), (!s3.tls_enabled).to_string()),
                (
                    "aws_virtual_hosted_style_request".into(),
                    (!s3.path_style_access).to_string(),
                ),
                ("aws_skip_signature".into(), "false".into()),
            ]);
            if !s3.security_token.is_empty() {
                options.insert("aws_session_token".into(), s3.security_token);
            }
        } else if binding.warehouse_uri.starts_with("oss://") {
            let oss = binding
                .oss
                .ok_or("OSS requires explicit catalog-scoped storage settings")?;
            let scheme = if oss.tls_enabled {
                "https://"
            } else {
                "http://"
            };
            if !oss.endpoint.starts_with(scheme)
                || oss.endpoint.len() <= scheme.len()
                || oss.endpoint.contains(['@', '?', '#'])
                || oss.region.trim().is_empty()
                || oss.access_key.trim().is_empty()
                || oss.secret_key.trim().is_empty()
            {
                return Err(
                    "OSS endpoint/TLS/region/credentials are incomplete or inconsistent".into(),
                );
            }
            options.extend([
                ("aws_endpoint".into(), oss.endpoint),
                ("aws_region".into(), oss.region),
                ("aws_access_key_id".into(), oss.access_key),
                ("aws_secret_access_key".into(), oss.secret_key),
                ("aws_allow_http".into(), (!oss.tls_enabled).to_string()),
                (
                    "aws_virtual_hosted_style_request".into(),
                    (!oss.path_style_access).to_string(),
                ),
                ("aws_skip_signature".into(), "false".into()),
            ]);
            if !oss.security_token.is_empty() {
                options.insert("aws_session_token".into(), oss.security_token);
            }
        } else if binding.s3.is_some() || binding.oss.is_some() {
            return Err("Local warehouse must not carry S3 or OSS credentials".into());
        }
        Ok(Self {
            catalog: binding.catalog.unwrap(),
            warehouse: binding.warehouse_uri,
            tenant: binding.tenant_id,
            options,
            #[cfg(pangrova_sdk_modern_storage)]
            registry: Arc::new(ObjectStoreRegistry::default()),
            #[cfg(pangrova_sdk_modern_storage)]
            artifact_client: Arc::new(Mutex::new(None)),
            #[cfg(pangrova_sdk_modern_storage)]
            runtime: crate::modern_read_ffi::runtime()?,
        })
    }

    pub(crate) fn require_binding(
        &self,
        catalog: &CatalogExecutionBinding,
        tenant: &str,
    ) -> Result<(), String> {
        if catalog != &self.catalog || tenant != self.tenant {
            return Err(
                "Metadata request differs from its Worker-local catalog or tenant binding".into(),
            );
        }
        Ok(())
    }

    pub(crate) fn require_uri(&self, uri: &str, tenant: Option<&str>) -> Result<(), String> {
        let (kind, path) = location(uri)?;
        let (root_kind, root) = location(&self.warehouse)?;
        if kind != root_kind
            || path == root
            || !path.starts_with(&root)
            || tenant.is_some_and(|value| value != self.tenant)
        {
            return Err(
                "Dataset URI or tenant escapes its catalog-scoped storage authority".into(),
            );
        }
        Ok(())
    }

    /// The source scope is the original literal provider namespace, not a credential.
    /// Match the canonical ObjectLocation route proof independently at the C ABI.
    pub(crate) fn require_source_revision_scope(&self, dataset_uri: &str, scope: &[u8]) -> Result<(), String> {
        if scope.is_empty() { return Ok(()); } // historical source authority
        self.require_uri(dataset_uri, None)?;
        self.require_exact_scope("managed-source-v2", dataset_uri, scope)
    }

    // The profile and its root are fixed by the original receipt authority.
    // Qualify literal path-style object storage origins for both S3 and OSS.
    pub(crate) fn require_file_revision_scope(&self, uri: &str, scope: &[u8], publication: Option<(PublishedFormat, &str)>)
            -> Result<(), String> {
        self.require_uri(uri, None)?;
        if scope.len() != 32 || uri.contains('%')
            || !(uri.starts_with("s3://") || uri.starts_with("oss://"))
            || self.options.get("aws_virtual_hosted_style_request").map(String::as_str) != Some("false") {
            return Err("Ordinary exact read requires its canonical path-style object storage route".into());
        }
        let endpoint = self.options.get("aws_endpoint").ok_or("Missing exact source endpoint")?;
        let origin = url::Url::parse(endpoint).map_err(|_| "Invalid exact source endpoint")?;
        if origin.path() != "/" || endpoint.ends_with('/') || origin.host().is_none()
            || !origin.username().is_empty() || origin.password().is_some()
            || origin.query().is_some() || origin.fragment().is_some() {
            return Err("Ordinary exact read requires a literal object storage origin".into());
        }
        match publication {
            Some((format, root)) => {
                self.require_uri(root, None)?;
                if root.ends_with('/') || !uri.strip_prefix(root).is_some_and(|suffix|
                    suffix.starts_with('/') && suffix.len() > 1 && !suffix.contains("//")) {
                    return Err("File is outside its original publication root".into());
                }
                self.require_exact_scope(format.revision_profile(), root, scope)
            }
            None => self.require_exact_scope("ordinary-source-file-v1", &self.warehouse, scope),
        }
    }

    fn require_exact_scope(&self, profile: &str, root_uri: &str, scope: &[u8]) -> Result<(), String> {
        let endpoint = self.options.get("aws_endpoint").ok_or("Missing exact source endpoint")?;
        let region = self.options.get("aws_region").ok_or("Missing exact source region")?;
        let path_style = match self.options.get("aws_virtual_hosted_style_request").map(String::as_str) {
            Some("true") => "false", Some("false") => "true",
            _ => return Err("Missing exact source path style".into()),
        };
        crate::exact_version_range::require_s3_scope(profile, root_uri, endpoint, region, path_style, scope)
    }

    pub(crate) async fn open_exact_version_reader(&self, uri: &str, version: &str, size: u64)
            -> Result<crate::exact_version_range::ExactVersionReader, String> {
        #[cfg(not(pangrova_sdk_modern_storage))]
        {
            let (store, path) = self.artifact_s3(uri)?;
            let region = self.options.get("aws_region").ok_or("Missing exact object region")?;
            crate::exact_version_range::ExactVersionReader::s3(&store, &path, region, version, size).await
        }
        #[cfg(pangrova_sdk_modern_storage)]
        {
            let (store, client, path) = self.artifact_transport(uri)?;
            let region = self.options.get("aws_region").ok_or("Missing exact object region")?;
            let tls = self.options.get("aws_allow_http").map(String::as_str) == Some("false");
            crate::exact_version_range::ExactVersionReader::in_session(
                &store, &client, &path, region, version, size, tls).await
        }
    }

    pub(crate) fn versioned_s3(&self, dataset_uri: &str, tenant: &str)
            -> Result<(object_store::aws::AmazonS3, object_store::path::Path), String> {
        self.s3_backend(dataset_uri, tenant, false)
    }

    // A task's bounded admission must not silently fund SDK payload retries.
    pub(crate) fn artifact_s3(&self, uri: &str)
            -> Result<(object_store::aws::AmazonS3, object_store::path::Path), String> {
        #[cfg(not(pangrova_sdk_modern_storage))]
        { self.s3_backend(uri, &self.tenant, true) }
        #[cfg(pangrova_sdk_modern_storage)]
        {
            let (store, _, path) = self.artifact_transport(uri)?;
            Ok((store, path))
        }
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn artifact_transport(&self, uri: &str)
            -> Result<(AmazonS3, HttpClient, object_store::path::Path), String> {
        self.require_uri(uri, Some(&self.tenant))?;
        let location = url::Url::parse(uri).map_err(|_| "Invalid versioned S3 object URI")?;
        if location.scheme() != "s3" { return Err("Storage generations require the bound S3 backend".into()); }
        let (_, path) = object_store::ObjectStoreScheme::parse(&location)
            .map_err(|_| "Invalid scoped S3 object path")?;
        let mut active = self.artifact_client.lock().unwrap_or_else(|failure| failure.into_inner());
        if active.is_none() {
            // Building an explicitly configured SDK client is local. No
            // provider or credential network wait under the owner mutex.
            let (store, _) = self.s3_backend(uri, &self.tenant, true)?;
            let endpoint = self.options.get("aws_endpoint").ok_or("Missing exact S3 endpoint")?;
            let origin = url::Url::parse(endpoint).map_err(|_| "Invalid scoped S3 endpoint")?;
            let client = HttpClient::new(crate::exact_s3_transport::client(&origin)?);
            *active = Some((store, client));
        }
        let (store, client) = active.as_ref().ok_or("Scoped S3 client initialization failed")?;
        Ok((store.clone(), client.clone(), path))
    }

    fn s3_backend(&self, dataset_uri: &str, tenant: &str, artifact: bool)
            -> Result<(object_store::aws::AmazonS3, object_store::path::Path), String> {
        self.require_uri(dataset_uri, Some(tenant))?;
        let uri = url::Url::parse(dataset_uri).map_err(|_| "Invalid versioned S3 dataset URI")?;
        if uri.scheme() != "s3" { return Err("Storage generations require the bound S3 backend".into()); }
        let (_, base) = object_store::ObjectStoreScheme::parse(&uri).map_err(|e| e.to_string())?;
        let mut builder = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(uri.host_str().ok_or("Missing versioned S3 bucket")?);
        for (key, value) in &self.options {
            builder = builder.with_config(key.parse().map_err(|_| "Invalid Worker S3 option")?, value);
        }
        if artifact {
            builder = builder.with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
                .with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() });
        }
        Ok((builder.build().map_err(|e| e.to_string())?, base))
    }

    #[cfg(not(pangrova_sdk_modern_storage))]
    pub(crate) fn params(&self, mut params: ObjectStoreParams) -> ObjectStoreParams {
        params
            .storage_options
            .get_or_insert_with(HashMap::new)
            .extend(self.options.clone());
        params
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn options_value(&self, key: &str) -> Option<String> {
        self.options.get(key).cloned()
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn static_params(&self) -> ObjectStoreParams {
        // The official Lance 15 accessor retains the supplied immutable
        // Worker-owned settings. No ambient provider or implicit refresh.
        ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(
                StorageOptionsAccessor::with_static_options(self.options.clone()))),
            ..Default::default()
        }
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }

    /// Original ordinary physical-file authority, not a retained revision.
    /// One configured provider owner remains scoped to this StorageContext.
    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) async fn ordinary_object_store(&self, uri: &str)
            -> Result<(Arc<dyn object_store::ObjectStore>, object_store::path::Path), String> {
        self.require_uri(uri, None)?;
        if uri.starts_with("s3://") {
            let (store, path) = self.artifact_s3(uri)?;
            Ok((Arc::new(store), path))
        } else {
            let (store, path) = lance_io::object_store::ObjectStore::from_uri_and_params(
                self.registry.clone(), uri, &self.static_params()).await
                .map_err(|_| "Cannot open scoped ordinary storage object")?;
            Ok((store.inner.clone(), path))
        }
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) async fn ordinary_range(&self, uri: &str, offset: u64, end: u64)
            -> Result<bytes::Bytes, String> {
        use object_store::ObjectStoreExt;
        let (store, path) = self.ordinary_object_store(uri).await?;
        if end > store.head(&path).await.map_err(|_| "Object size unavailable")?.size {
            return Err("Object range exceeds its immutable object".into());
        }
        store.get_range(&path, offset..end).await
            .map_err(|_| "Object range was not acknowledged".into())
    }
}

fn normalized(uri: &str) -> Result<(), String> {
    location(uri).map(|_| ())
}

fn location(uri: &str) -> Result<(String, std::path::PathBuf), String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{
        OssExecutionSettings as OssSettings, S3ExecutionSettings as S3Settings,
    };

    fn binding(warehouse: &str) -> Binding {
        Binding {
            catalog: Some(CatalogExecutionBinding {
                catalog_name: "lake".into(),
                connector_provider: "lance".into(),
                catalog_revision: 1,
                ..Default::default()
            }),
            tenant_id: "tenant-a".into(),
            warehouse_uri: warehouse.into(),
            s3: None,
            oss: None,
        }
    }

    #[test]
    fn exact_managed_source_scope_matches_shared_filesystem_golden() {
        let mut value = binding("s3://bucket/warehouse");
        value.s3 = Some(S3Settings { endpoint: "https://localhost:9000".into(),
            region: "us-east-1".into(), path_style_access: true, tls_enabled: true,
            access_key: "fixture".into(), secret_key: "fixture-secret".into(), ..Default::default() });
        let storage = StorageContext::decode(&value.encode_to_vec()).unwrap();
        let scope = (0..64).step_by(2).map(|offset| u8::from_str_radix(
            &"56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c"[offset..offset+2], 16).unwrap())
            .collect::<Vec<_>>();
        storage.require_source_revision_scope("s3://bucket/warehouse/table.lance", &scope).unwrap();
        assert!(storage.require_source_revision_scope("s3://bucket/warehouse/other", &scope).is_err());
        value.s3.as_mut().unwrap().region = "us-west-1".into();
        let changed = StorageContext::decode(&value.encode_to_vec()).unwrap();
        assert!(changed.require_source_revision_scope("s3://bucket/warehouse/table.lance", &scope).is_err());
        assert!(changed.require_source_revision_scope("s3://bucket/warehouse/table.lance", &[]).is_ok());
    }

    #[test]
    fn oss_maps_to_the_same_aws_options_as_s3_and_rejects_without_credentials() {
        let mut value = binding("oss://bucket/warehouse");
        assert_eq!(
            StorageContext::decode(&value.encode_to_vec()).err().as_deref(),
            Some("OSS requires explicit catalog-scoped storage settings")
        );
        value.oss = Some(OssSettings {
            endpoint: "http://oss-cn-hangzhou.example.com".into(),
            region: "cn-hangzhou".into(),
            path_style_access: true,
            tls_enabled: false,
            access_key: "oss-access".into(),
            secret_key: "oss-secret".into(),
            ..Default::default()
        });
        let storage = StorageContext::decode(&value.encode_to_vec()).unwrap();
        assert_eq!(storage.options.get("aws_endpoint").unwrap(), "http://oss-cn-hangzhou.example.com");
        assert_eq!(storage.options.get("aws_region").unwrap(), "cn-hangzhou");
        assert_eq!(storage.options.get("aws_access_key_id").unwrap(), "oss-access");
        assert_eq!(storage.options.get("aws_secret_access_key").unwrap(), "oss-secret");
        assert_eq!(storage.options.get("aws_allow_http").unwrap(), "true");
        assert_eq!(storage.options.get("aws_virtual_hosted_style_request").unwrap(), "false");
        for uri in ["/warehouse", "s3://bucket/warehouse"] {
            let mut mismatched = binding(uri);
            mismatched.oss = Some(Default::default());
            assert!(StorageContext::decode(&mismatched.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn exact_catalog_tenant_and_path_are_fenced_before_io() {
        let value = binding("/data/foo");
        let storage = StorageContext::decode(&value.encode_to_vec()).unwrap();
        storage
            .require_uri("/data/foo/table.lance", Some("tenant-a"))
            .unwrap();
        storage
            .require_uri("file:/data/foo/table.lance", None)
            .unwrap();
        storage
            .require_uri("file:///data/foo/table.lance", None)
            .unwrap();
        storage
            .require_uri("file:/data/foo/caf%C3%A9.lance", None)
            .unwrap();
        assert!(storage
            .require_uri("file://remote/data/foo/table.lance", None)
            .is_err());
        assert!(storage
            .require_uri("file:/data/foo/%2fescape", None)
            .is_err());
        storage
            .require_binding(value.catalog.as_ref().unwrap(), "tenant-a")
            .unwrap();
        assert!(storage
            .require_uri("/data/foobar/table.lance", None)
            .is_err());
        assert!(storage
            .require_uri("/data/foo/../bar/table.lance", None)
            .is_err());
        assert!(storage
            .require_uri("/data/foo/%2e%2e/table.lance", None)
            .is_err());
        assert!(storage
            .require_uri("/data/foo/table.lance", Some("tenant-b"))
            .is_err());
        assert!(storage
            .require_binding(&CatalogExecutionBinding::default(), "tenant-a")
            .is_err());
    }

    #[test]
    fn s3_requires_explicit_credentials_and_sets_only_scoped_options() {
        let mut value = binding("s3://bucket/warehouse");
        assert!(StorageContext::decode(&value.encode_to_vec()).is_err());
        value.s3 = Some(S3Settings {
            endpoint: "http://minio.example.invalid:9000".into(),
            region: "test-region".into(),
            path_style_access: true,
            tls_enabled: false,
            access_key: "catalog-access".into(),
            secret_key: "catalog-secret".into(),
            security_token: String::new(),
        });
        let storage = StorageContext::decode(&value.encode_to_vec()).unwrap();
        #[cfg(not(pangrova_sdk_modern_storage))]
        let params = storage.params(ObjectStoreParams::default());
        #[cfg(not(pangrova_sdk_modern_storage))]
        let options = params.storage_options.unwrap();
        #[cfg(pangrova_sdk_modern_storage)]
        let params = storage.static_params();
        #[cfg(pangrova_sdk_modern_storage)]
        let options = params.storage_options().unwrap();
        assert_eq!(
            options.get("aws_endpoint").unwrap(),
            "http://minio.example.invalid:9000"
        );
        assert_eq!(options.get("aws_access_key_id").unwrap(), "catalog-access");
        assert_eq!(
            options.get("aws_secret_access_key").unwrap(),
            "catalog-secret"
        );
        assert_eq!(options.get("aws_region").unwrap(), "test-region");
        assert_eq!(options.get("aws_allow_http").unwrap(), "true");
        assert_eq!(
            options.get("aws_virtual_hosted_style_request").unwrap(),
            "false"
        );
        assert!(!options.contains_key("aws_session_token"));
        value.s3.as_mut().unwrap().tls_enabled = true;
        assert!(StorageContext::decode(&value.encode_to_vec()).is_err());
        value.s3.as_mut().unwrap().tls_enabled = false;
        value.s3.as_mut().unwrap().secret_key.clear();
        assert!(StorageContext::decode(&value.encode_to_vec()).is_err());
    }

    #[test]
    fn malformed_or_oversized_storage_never_falls_back_to_environment() {
        assert!(StorageContext::decode(&[]).is_err());
        assert!(StorageContext::decode(&vec![0; 64 * 1024 + 1]).is_err());
        assert!(StorageContext::decode(&binding("relative/path").encode_to_vec()).is_err());
        assert!(StorageContext::decode(&binding("gs://bucket/table").encode_to_vec()).is_err());
    }
}

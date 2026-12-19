//! Decodes the canonical Worker-local ObjectStoreExecutionBinding, never ambient credentials.
use lance_io::object_store::ObjectStoreParams;
#[cfg(any(test, not(pangrova_sdk_modern_storage)))]
use std::collections::HashMap;
#[cfg(pangrova_sdk_modern_storage)]
use std::sync::Arc;
#[cfg(pangrova_sdk_modern_storage)]
use lance_io::object_store::{ObjectStoreRegistry, storage_options::StorageOptionsAccessor};
#[cfg(pangrova_sdk_modern_storage)]
use object_store::{aws::AmazonS3, client::HttpClient};
use pangrova_native_filesystem::S3Session;

use crate::canonical::pangrova::protocol::v2::{
    CatalogExecutionBinding,
};

use crate::filesystem_source_context::FilesystemSourceContext;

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
        if uri.starts_with("s3://") {
            return Ok(Self::S3ConditionalPut);
        }
        if uri.starts_with("oss://") {
            return Err("Lance OSS requires its original qualified V4 provider owner".into());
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
    binding: FilesystemSourceContext,
    // The same decoded immutable owner survives each scoped call. No
    // shared provider client across catalog deployments/tenants/tasks.
    #[cfg(pangrova_sdk_modern_storage)]
    registry: Arc<ObjectStoreRegistry>,
    #[cfg(pangrova_sdk_modern_storage)]
    scoped_s3_session: Option<S3Session>,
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
            binding: FilesystemSourceContext {
                catalog: CatalogExecutionBinding::default(),
                warehouse,
                tenant: "tenant".into(),
                options: HashMap::new(),
                oss: None,
            },
            #[cfg(pangrova_sdk_modern_storage)]
            registry: Arc::new(ObjectStoreRegistry::default()),
            #[cfg(pangrova_sdk_modern_storage)]
            scoped_s3_session: None,
            #[cfg(pangrova_sdk_modern_storage)]
            runtime: crate::modern_read_ffi::runtime().expect("local test runtime"),
        }
    }
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let binding = FilesystemSourceContext::decode(bytes)?;
        // The official OSS feature resolves the correct table-format cohort,
        // not the original Worker V4 owner. Do not allow the default Lance
        // registry to select an unqualified OSS implementation.
        if binding.oss.is_some() {
            return Err("Lance OSS requires its original qualified V4 provider owner".into());
        }
        #[cfg(pangrova_sdk_modern_storage)]
        let runtime = crate::modern_read_ffi::runtime()?;
        #[cfg(pangrova_sdk_modern_storage)]
        let scoped_s3_session = if binding.warehouse.starts_with("s3://") {
            Some(S3Session::new(binding.warehouse.clone(), binding.options.clone(), runtime.clone())?)
        } else { None };
        Ok(Self {
            binding,
            #[cfg(pangrova_sdk_modern_storage)]
            registry: Arc::new(ObjectStoreRegistry::default()),
            #[cfg(pangrova_sdk_modern_storage)]
            scoped_s3_session,
            #[cfg(pangrova_sdk_modern_storage)]
            runtime,
        })
    }

    pub(crate) fn filesystem_source_context(&self) -> &FilesystemSourceContext { &self.binding }

    pub(crate) fn require_binding(
        &self, catalog: &CatalogExecutionBinding, tenant: &str,
    ) -> Result<(), String> {
        self.binding.require_binding(catalog, tenant)
    }

    pub(crate) fn require_uri(&self, uri: &str, tenant: Option<&str>) -> Result<(), String> {
        self.binding.require_uri(uri, tenant)
    }

    pub(crate) fn require_source_revision_scope(&self, dataset_uri: &str, scope: &[u8]) -> Result<(), String> {
        self.binding.require_source_revision_scope(dataset_uri, scope)
    }

    pub(crate) async fn open_exact_version_reader(&self, uri: &str, version: &str, size: u64)
            -> Result<crate::exact_version_range::ExactVersionReader, String> {
        #[cfg(not(pangrova_sdk_modern_storage))]
        {
            let (store, path) = self.artifact_s3(uri)?;
            let region = self.binding.options.get("aws_region").ok_or("Missing exact object region")?;
            crate::exact_version_range::ExactVersionReader::s3(&store, &path, region, version, size).await
        }
        #[cfg(pangrova_sdk_modern_storage)]
        {
            self.require_uri(uri, None)?;
            self.scoped_s3_session()?.open_exact_version_reader(uri, version, size).await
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
        { self.s3_backend(uri, &self.binding.tenant, true) }
        #[cfg(pangrova_sdk_modern_storage)]
        {
            let (store, _, path) = self.artifact_transport(uri)?;
            Ok((store, path))
        }
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn artifact_transport(&self, uri: &str)
            -> Result<(AmazonS3, HttpClient, object_store::path::Path), String> {
        self.require_uri(uri, Some(&self.binding.tenant))?;
        self.scoped_s3_session()?.transport(uri)
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn scoped_s3_session(&self) -> Result<&S3Session, String> {
        self.scoped_s3_session.as_ref().ok_or_else(|| "Storage generations require the bound S3 backend".into())
    }

    fn s3_backend(&self, dataset_uri: &str, tenant: &str, artifact: bool)
            -> Result<(object_store::aws::AmazonS3, object_store::path::Path), String> {
        self.require_uri(dataset_uri, Some(tenant))?;
        let uri = url::Url::parse(dataset_uri).map_err(|_| "Invalid versioned S3 dataset URI")?;
        if uri.scheme() != "s3" { return Err("Storage generations require the bound S3 backend".into()); }
        let (_, base) = object_store::ObjectStoreScheme::parse(&uri).map_err(|e| e.to_string())?;
        let mut builder = object_store::aws::AmazonS3Builder::new()
            .with_client_options(pangrova_native_filesystem::s3_client_options()?)
            .with_bucket_name(uri.host_str().ok_or("Missing versioned S3 bucket")?);
        for (key, value) in &self.binding.options {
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
            .extend(self.binding.options.clone());
        params
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn options_value(&self, key: &str) -> Option<String> {
        self.binding.options.get(key).cloned()
    }

    #[cfg(pangrova_sdk_modern_storage)]
    pub(crate) fn static_params(&self) -> ObjectStoreParams {
        // The official Lance 15 accessor retains the supplied immutable
        // Worker-owned settings. No ambient provider or implicit refresh.
        ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(
                StorageOptionsAccessor::with_static_options(self.binding.options.clone()))),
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

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use crate::canonical::pangrova::protocol::v2::ObjectStoreExecutionBinding as Binding;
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
            ..Default::default()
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
    fn oss_retains_its_own_typed_settings_without_aws_options() {
        use crate::canonical::pangrova::protocol::v2::oss_execution_settings::AddressingMode;
        let mut value = binding("oss://bucket/warehouse");
        assert_eq!(
            FilesystemSourceContext::decode(&value.encode_to_vec()).err().as_deref(),
            Some("OSS requires explicit catalog-scoped storage settings")
        );
        for (addressing, endpoint, path_style) in [
            (AddressingMode::PathStyle, "https://oss-cn-hangzhou.example.com", true),
            (AddressingMode::VirtualHosted, "https://oss-cn-hangzhou.example.com", false),
            (AddressingMode::Cname, "https://oss-owner.example.com", false),
        ] {
            let settings = OssSettings {
                endpoint: endpoint.into(),
                region: "cn-hangzhou".into(),
                path_style_access: path_style,
                tls_enabled: true,
                access_key: "oss-access".into(),
                secret_key: "oss-secret".into(),
                security_token: "fixture-session".into(),
                addressing_mode: addressing as i32,
            };
            value.oss = Some(settings.clone());
            let bytes = value.encode_to_vec();
            let neutral = FilesystemSourceContext::decode(&bytes).unwrap();
            assert_eq!(neutral.oss.as_ref(), Some(&settings));
            assert!(neutral.options.is_empty());
            neutral.require_uri("oss://bucket/warehouse/table.lance", Some("tenant-a")).unwrap();
            assert_eq!(StorageContext::decode(&bytes).err().as_deref(),
                Some("Lance OSS requires its original qualified V4 provider owner"));
        }
        assert_eq!(AtomicCommitStore::for_uri("s3://bucket/warehouse/table.lance").unwrap(),
            AtomicCommitStore::S3ConditionalPut);
        assert_eq!(AtomicCommitStore::for_uri("/warehouse/table.lance").unwrap(),
            AtomicCommitStore::Local);
        // The capability remains unqualified, rather than silently selecting
        // an S3 conditional implementation for a different provider.
        assert_eq!(AtomicCommitStore::for_uri("oss://bucket/warehouse/table.lance").err().as_deref(),
            Some("Lance OSS requires its original qualified V4 provider owner"));
        for uri in ["/warehouse", "s3://bucket/warehouse"] {
            let mut mismatched = binding(uri);
            mismatched.oss = Some(Default::default());
            assert!(FilesystemSourceContext::decode(&mismatched.encode_to_vec()).is_err());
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

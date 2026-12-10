//! Original canonical Worker-local filesystem binding and exact source scope.
//! This module owns the existing route checks, not any table-format SDK registry.
use std::collections::HashMap;
use prost::Message;
use pangrova_native_filesystem::location;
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

#[derive(Clone)]
pub(crate) struct FilesystemSourceContext {
    pub(crate) catalog: CatalogExecutionBinding,
    pub(crate) warehouse: String,
    pub(crate) tenant: String,
    pub(crate) options: HashMap<String, String>,
}

impl FilesystemSourceContext {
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

}

fn normalized(uri: &str) -> Result<(), String> {
    location(uri).map(|_| ())
}



//! Literal physical paths of the original S3/OSS Lance table, not authorization.
use super::{CodecError, SourceIdentity};

impl SourceIdentity {
    /// The source's table_id is opaque. This internal UUID follows the source across
    /// renames, catalog updates and native commits, and never depends on the URI.
    pub fn table_uuid(&self) -> Result<[u8; 16], CodecError> {
        use sha2::{Digest, Sha256};
        self.append(&mut Vec::new())?;
        let mut p = b"PANGROVA-META-LANCE-TABLE-IDENTITY-V1\0".to_vec();
        for value in [
            &self.table.tenant,
            &self.table.catalog,
            &self.deployment_incarnation,
            &self.table_id,
        ] {
            crate::command::framed(&mut p, value.as_bytes())?;
        }
        p.extend(self.generation.to_be_bytes());
        let mut uuid = [0; 16];
        uuid.copy_from_slice(&Sha256::digest(p)[..16]);
        uuid[6] = (uuid[6] & 0x0f) | 0x80;
        uuid[8] = (uuid[8] & 0x3f) | 0x80;
        Ok(uuid)
    }

    /// A location change cannot transfer the prior root's authorization.
    pub fn table_root_sha256(&self) -> Result<[u8; 32], CodecError> {
        use sha2::{Digest, Sha256};
        self.append(&mut Vec::new())?;
        let mut p = b"PANGROVA-META-LANCE-TABLE-ROOT-V1\0".to_vec();
        p.extend(self.exact_storage_scope_sha256);
        crate::command::framed(&mut p, self.dataset_uri.as_bytes())?;
        Ok(Sha256::digest(p).into())
    }

    /// A bucket is never the dataset itself: the source must be a concrete table
    /// below its selected warehouse. Catalog and storage ownership are separate gates.
    pub(super) fn remote_dataset_prefix(&self) -> Result<&str, CodecError> {
        let root = self
            .dataset_uri
            .strip_prefix("s3://")
            .or_else(|| self.dataset_uri.strip_prefix("oss://"))
            .ok_or(CodecError::Inconsistent)?;
        let (bucket, prefix) = root.split_once('/').ok_or(CodecError::Inconsistent)?;
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        {
            return Err(CodecError::Inconsistent);
        }
        valid_literal_path(prefix)?;
        Ok(prefix)
    }

    /// Resolve the selected manifest/extent's relative object key, never a URI alias.
    pub fn source_object_key(&self, relative: &str) -> Result<String, CodecError> {
        if relative.len() > 1024 {
            return Err(CodecError::Inconsistent);
        }
        valid_literal_path(relative)?;
        Ok(format!("{}/{relative}", self.remote_dataset_prefix()?))
    }
}

fn valid_literal_path(key: &str) -> Result<(), CodecError> {
    if key
        .split('/')
        .any(|part| part.is_empty() || part == "." || part == "..")
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'='))
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

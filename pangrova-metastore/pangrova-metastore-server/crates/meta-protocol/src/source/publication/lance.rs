//! Literal physical paths of the original S3/OSS Lance table, not authorization.
use super::{CodecError, SourceIdentity};

impl SourceIdentity {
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

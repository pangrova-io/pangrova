// SPDX-License-Identifier: Apache-2.0
//! A provider version is never inferred from an index path or checksum. The same enrolled
//! builder commits START before PUT and the original ACK before attempting exact readback.
use super::*;
use crate::object::require_object_key;
use crate::object::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider};

pub const MAX_BYTES: u64 = 50 * 1024 * 1024;
type Result<T> = std::result::Result<T, CodecError>;

pub fn remote(path: &str) -> bool {
    path.starts_with("s3://") || path.starts_with("oss://")
}
fn parts(uri: &str) -> Result<(ObjectProvider, &str, &str)> {
    let (provider, rest) = uri
        .strip_prefix("s3://")
        .map(|rest| (ObjectProvider::S3, rest))
        .or_else(|| {
            uri.strip_prefix("oss://")
                .map(|rest| (ObjectProvider::Oss, rest))
        })
        .ok_or(CodecError::Kind)?;
    let (bucket, key) = rest.split_once('/').ok_or(CodecError::Bounds)?;
    if bucket.is_empty()
        || bucket.len() > 63
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    {
        return Err(CodecError::NonCanonical);
    }
    require_object_key(key)?;
    Ok((provider, bucket, key))
}

pub(super) fn require_path(uri: &str) -> Result<()> {
    parts(uri).map(|_| ())
}
pub fn requires_target(uri: &str, target: &ImmutableObjectTarget) -> Result<()> {
    let (provider, _, key) = parts(uri)?;
    target.validate(MAX_BYTES)?;
    require_hash(&target.scope_sha256)?;
    require_hash(&target.content_sha256)?;
    if provider != target.provider || key != target.object_key {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

pub fn requires_original(
    uri: &str,
    original: &ImmutableObjectRef,
    size: u64,
    checksum: &[u8; 32],
) -> Result<()> {
    let (provider, _, key) = parts(uri)?;
    original.validate(MAX_BYTES)?;
    require_hash(&original.scope_sha256)?;
    if provider != original.provider
        || key != original.object_key
        || original.size_bytes as u64 != size
        || &original.content_sha256 != checksum
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

/// Non-secret route preimage. It must first reconstruct the independently signed read route,
/// then the separate scalar output route, under the original physical table only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Route {
    pub endpoint: String,
    pub region: String,
    pub mode: u8,
    pub encryption: String,
    pub kms: String,
}
impl Route {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<()> {
        if !matches!(self.mode, 1..=3) {
            return Err(CodecError::Kind);
        }
        field(out, &self.endpoint, 1024)?;
        field(out, &self.region, 256)?;
        out.push(self.mode);
        for value in [&self.encryption, &self.kms] {
            if value.len() > 1024 || value.chars().any(char::is_control) {
                return Err(CodecError::Bounds);
            }
            framed(out, value.as_bytes())?;
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let endpoint = text(r, 1024)?;
        let region = text(r, 256)?;
        let mode = r.u8()?;
        let mut optional = || String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8);
        Ok(Self {
            endpoint,
            region,
            mode,
            encryption: optional()?,
            kms: optional()?,
        })
    }
    fn scope(&self, profile: &str, root: &str) -> Result<[u8; 32]> {
        let (provider, bucket, key) = parts(root)?;
        let provider = match provider {
            ObjectProvider::S3 => "S3",
            ObjectProvider::Oss => "OSS",
        };
        let (domain, mode) = match self.mode {
            1 => ("pangrova-object-route-v1", "false"),
            2 => ("pangrova-object-route-v1", "true"),
            3 if provider == "OSS" => ("pangrova-object-route-v2", "cname"),
            _ => return Err(CodecError::Kind),
        };
        let mut digest = Sha256::new();
        for part in [
            domain,
            profile,
            provider,
            bucket,
            key,
            &self.endpoint,
            &self.region,
            key,
            mode,
            &self.encryption,
            &self.kms,
        ] {
            digest.update((part.len() as u32).to_be_bytes());
            digest.update(part.as_bytes());
        }
        Ok(digest.finalize().into())
    }
    pub fn authorizes(
        &self,
        table: &str,
        original: &ImmutableObjectRef,
        artifact: &str,
        target: &ImmutableObjectTarget,
    ) -> bool {
        let table = table.trim_end_matches('/');
        let mut fields = artifact.rsplitn(9, '/');
        if fields.by_ref().nth(7) != Some("v3") {
            return false;
        }
        let Some(base) = fields.next() else {
            return false;
        };
        let Some(beneath) = base.strip_prefix(table).and_then(|s| s.strip_prefix('/')) else {
            return false;
        };
        // An unsupported catalog-wide sibling namespace has no independently signed root.
        if beneath != "indexes" || requires_target(artifact, target).is_err() {
            return false;
        }
        self.scope("iceberg-warehouse", table)
            .is_ok_and(|scope| scope == original.scope_sha256)
            && original.provider == target.provider
            && self
                .scope("scalar-index", base)
                .is_ok_and(|scope| scope == target.scope_sha256)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Started {
    pub target: ImmutableObjectTarget,
    pub original: Option<ImmutableObjectRef>,
}
impl Started {
    pub(super) fn append(&self, p: &mut Vec<u8>, path: &str) -> Result<()> {
        requires_target(path, &self.target)?;
        self.target.append(p, MAX_BYTES)?;
        p.push(u8::from(self.original.is_some()));
        if let Some(original) = &self.original {
            self.target.require_matches(original, MAX_BYTES)?;
            original.append(p, MAX_BYTES)?;
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            target: ImmutableObjectTarget::read(r, MAX_BYTES)?,
            original: match r.u8()? {
                0 => None,
                1 => Some(ImmutableObjectRef::read(r, MAX_BYTES)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn route() -> Route {
        Route {
            endpoint: "https://oss.example.invalid".into(),
            region: "cn-test".into(),
            mode: 1,
            encryption: "SSE_KMS".into(),
            kms: "key".into(),
        }
    }
    #[test]
    fn output_scope_must_reconstruct_the_signed_reader_and_independent_scalar_namespace() {
        let r = route();
        let table = "oss://bucket/tables/a";
        let root = format!("{table}/indexes");
        let path = format!("{root}/v3/c/s/t/id/g0/attempt/file.idx");
        let original = ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: r.scope("iceberg-warehouse", table).unwrap(),
            object_key: "tables/a/metadata/m.json".into(),
            version_id: "original".into(),
            size_bytes: 10,
            content_sha256: [2; 32],
        };
        let target = ImmutableObjectTarget {
            provider: ObjectProvider::Oss,
            scope_sha256: r.scope("scalar-index", &root).unwrap(),
            object_key: "tables/a/indexes/v3/c/s/t/id/g0/attempt/file.idx".into(),
            size_bytes: 250,
            content_sha256: [9; 32],
        };
        assert!(r.authorizes(table, &original, &path, &target));
        assert!(!r.authorizes(table, &original, &path.replace("bucket", "other"), &target));
        assert!(!r.authorizes(
            table,
            &original,
            &path,
            &ImmutableObjectTarget {
                scope_sha256: original.scope_sha256,
                ..target.clone()
            }
        ));
        for other in [
            Route {
                endpoint: "https://replacement".into(),
                ..r.clone()
            },
            Route {
                mode: 2,
                ..r.clone()
            },
            Route {
                kms: "other".into(),
                ..r.clone()
            },
        ] {
            assert!(!other.authorizes(table, &original, &path, &target));
        }
        assert!(requires_target("oss://bucket/other/../one", &target).is_err());
        let ack = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: "only-provider-ack".into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        };
        let a = Started {
            target: target.clone(),
            original: Some(ack.clone()),
        };
        let mut bytes = vec![];
        a.append(&mut bytes, &path).unwrap();
        let mut reader = Cursor::new(&bytes);
        assert_eq!(Started::read(&mut reader).unwrap(), a);
        reader.finish().unwrap();
        assert!(
            Started {
                target,
                original: Some(ImmutableObjectRef {
                    content_sha256: [5; 32],
                    ..ack
                })
            }
            .append(&mut vec![], &path)
            .is_err()
        );
    }
}

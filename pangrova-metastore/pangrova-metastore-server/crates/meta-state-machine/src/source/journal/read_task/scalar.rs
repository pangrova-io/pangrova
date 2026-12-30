// SPDX-License-Identifier: Apache-2.0
//! Grant no index bytes solely from a valid source scan. Re-open the current declaration,
//! exact publication, original acknowledged slot and protected source at one Raft cut.
use super::*;
use meta_protocol::managed::iceberg::{IcebergInput, IcebergTaskSelection, ManagedTableTarget};
use meta_protocol::object::ObjectProvider;
use meta_protocol::source::acl::IcebergReadRole;
use meta_protocol::source::indexing::{self, build::Id, publication::Mapping};
use meta_protocol::source::publication::SourceCell;

#[derive(Clone, Debug)]
pub struct ScalarSelection {
    pub id: Id,
    pub epoch: u64,
    pub artifact: [u8; 32],
    pub field: String,
    pub value: i64,
}
impl ScalarSelection {
    pub fn valid(&self) -> bool {
        self.id.index != [0; 16]
            && self.id.generation <= i32::MAX as u32
            && self.epoch > 0
            && self.artifact != [0; 32]
            && !self.field.is_empty()
            && self.field.len() <= 128
            && self
                .field
                .bytes()
                .enumerate()
                .all(|(i, b)| b == b'_' || b.is_ascii_lowercase() || i > 0 && b.is_ascii_digit())
    }
}

fn acknowledged(mapping: &Mapping, kind: u8, value: i64) -> Option<[u8; 32]> {
    let ack = mapping.original.as_ref()?;
    indexing::remote::requires_original(&mapping.artifact, ack, mapping.size, &mapping.checksum)
        .ok()?;
    let mut h = Sha256::new();
    h.update(b"PANGROVA-ICEBERG-SCALAR-INDEX-ACK-V1\0");
    h.update([kind]);
    h.update(value.to_be_bytes());
    fn frame(h: &mut Sha256, s: &str) -> Option<()> {
        h.update(u16::try_from(s.len()).ok()?.to_be_bytes());
        h.update(s.as_bytes());
        Some(())
    }
    frame(&mut h, &mapping.artifact)?;
    h.update([ack.provider as u8]);
    h.update(ack.scope_sha256);
    frame(&mut h, &ack.object_key)?;
    frame(&mut h, &ack.version_id)?;
    h.update(ack.size_bytes.to_be_bytes());
    h.update(ack.content_sha256);
    Some(h.finalize().into())
}

pub(super) fn authorized(
    cut: &mut Selected<'_, '_>,
    principal: &str,
    s: &ScalarSelection,
    reader: &IcebergTaskSelection,
    actual: &IcebergInput,
) -> io::Result<bool> {
    if !s.valid() || !reader.admits(actual) || actual.policy.metadata.provider != ObjectProvider::S3
    {
        return Ok(false);
    }
    let t = &actual.table;
    let root = ManagedTableTarget {
        tenant: t.tenant.clone(),
        catalog: t.catalog.clone(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        schema: t.namespace.clone(),
        table: t.table.clone(),
        table_uuid: t.table_uuid,
    };
    let g = cut.generation;
    let Some(SourceCell::Index(directory)) = cut.source(indexing::key(g, &root).map_err(err)?)?
    else {
        return Ok(false);
    };
    let Some(binding) = crate::source::table::identity::binding(cut, &root, principal, false)?
    else {
        return Ok(false);
    };
    if directory.target != root
        || directory.root_sha256 != binding.root_sha256
        || binding.catalog_revision != reader.catalog_revision
    {
        return Ok(false);
    }
    let Some(entry) = directory.rows.iter().find(|r| {
        !r.identity.dropped
            && r.identity.index_id == s.id.index
            && r.identity.generation == s.id.generation
            && r.definition.snapshot == actual.snapshot
            && matches!(r.definition.kind, 1 | 3 | 6 | 7)
            && r.definition.columns.as_slice() == [s.field.as_str()]
    }) else {
        return Ok(false);
    };
    let Some(SourceCell::IndexBuild(build)) = cut.source(s.id.key(g).map_err(err)?)? else {
        return Ok(false);
    };
    if build.id != s.id
        || build.target != root
        || !build.matches(&directory)
        || build.definition != entry.definition
    {
        return Ok(false);
    }
    let Some(SourceCell::IndexHead(head)) =
        cut.source(indexing::publication::head_key(g, &s.id.index).map_err(err)?)?
    else {
        return Ok(false);
    };
    if head.id != s.id || head.revision != s.epoch {
        return Ok(false);
    }
    let Some(SourceCell::IndexHistory(row)) =
        cut.source(indexing::publication::history_key(g, &s.id).map_err(err)?)?
    else {
        return Ok(false);
    };
    if row.head().map_err(err)? != head
        || row.intent.snapshot != actual.snapshot
        || row.intent.catalog_revision != reader.catalog_revision
        || !row.intent.matches_table(t)
        || row.intent.files.len() != 1
    {
        return Ok(false);
    }
    let mapping = &row.intent.files[0];
    let Some(data) = actual
        .policy
        .members
        .iter()
        .find(|m| m.role == IcebergReadRole::Data)
    else {
        return Ok(false);
    };
    let Some(bucket) = t
        .location
        .strip_prefix("s3://")
        .and_then(|rest| rest.split_once('/'))
        .map(|(bucket, _)| bucket)
    else {
        return Ok(false);
    };
    if mapping.data != format!("s3://{bucket}/{}", data.revision.object_key)
        || acknowledged(mapping, entry.definition.kind, s.value) != Some(s.artifact)
    {
        return Ok(false);
    }
    let key = indexing::custody::key(g, &s.id, &row.intent.owner, mapping.sequence).map_err(err)?;
    Ok(
        matches!(cut.source(key)?,Some(SourceCell::IndexArtifact(c)) if c.id==s.id && c.owner==row.intent.owner
            && c.sealed.as_ref()==Some(mapping) && c.started.as_ref().and_then(|a|a.original.as_ref())==mapping.original.as_ref())
            && !cut.exhausted,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::object::ImmutableObjectRef;

    #[test]
    fn original_scalar_ack_binds_physical_bytes_kind_and_literal() {
        let key = "warehouse/17/indexes/v3/warehouse/raw/events/00000000-0000-4000-8000-000000000066/g0/00000000-0000-4000-8000-000000000077/f0209d9293a42957f8df8f9c3322b994.idx";
        let original = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [0xa4; 32],
            object_key: key.into(),
            version_id: "version-1".into(),
            size_bytes: 256,
            content_sha256: [0x98; 32],
        };
        let mut mapping = Mapping {
            data: "s3://bucket/warehouse/17/data/a.parquet".into(),
            artifact: format!("s3://bucket/{key}"),
            rows: 5,
            size: 256,
            checksum: [0x98; 32],
            snapshot: "91".into(),
            sequence: 0,
            original: Some(original),
        };
        let original = acknowledged(&mapping, 1, 24).expect("exact scope/version");
        assert_eq!(
            original,
            [
                0x52, 0x3e, 0x2a, 0x24, 0x5c, 0xa2, 0x49, 0x74, 0xe9, 0x98, 0x04, 0xb7, 0x3b, 0x69,
                0x43, 0xce, 0xf2, 0x4a, 0x47, 0x06, 0x1a, 0x98, 0x2d, 0xc6, 0xb7, 0x77, 0x55, 0xc2,
                0x4f, 0x35, 0x30, 0x89
            ]
        );
        assert_ne!(acknowledged(&mapping, 3, 24), Some(original));
        assert_ne!(acknowledged(&mapping, 1, 25), Some(original));
        mapping.original.as_mut().unwrap().version_id = "version-2".into();
        assert_ne!(acknowledged(&mapping, 1, 24), Some(original));
        mapping.checksum = [0x13; 32];
        assert_eq!(acknowledged(&mapping, 1, 24), None);
    }
}

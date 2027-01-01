// SPDX-License-Identifier: Apache-2.0
//! Admit the actual original complete Iceberg objects, not a graph declaring the right row count.
use super::{text, FrozenPage, Graph, Kind};
use crate::{
    managed::iceberg::IcebergSnapshot,
    source::{
        acl::{IcebergReadPolicy, IcebergReadRole},
        generation::Submission,
    },
};
use base64::{engine::general_purpose::STANDARD, Engine};
use meta_capability::original_v2::pangrova::protocol::v2::{
    file_split_detail::Connector, DataSplit,
};
use prost::Message;
use sha2::{Digest, Sha256};
fn hex(x: &[u8]) -> String {
    crate::source::indexing::publication::hex(x)
}
fn original_id(data: &DataSplit) -> Option<String> {
    let rev = data.exact_source_revision.as_ref()?;
    let catalog = data.catalog.as_ref()?;
    let detail = data.file_detail.as_ref()?;
    let Connector::Iceberg(ice) = detail.connector.as_ref()? else {
        return None;
    };
    let mut h = Sha256::new();
    let mut field = |x: &[u8]| {
        h.update(u32::try_from(x.len()).ok()?.to_be_bytes());
        h.update(x);
        Some(())
    };
    for x in [
        "pangrova-data-split-exact-v1",
        &data.connector_id,
        &data.source_id,
        &data.source_snapshot,
        &data.data_object_id,
        &data.opaque_location,
        &data.start_offset.to_string(),
        &data.length.to_string(),
    ] {
        field(x.as_bytes())?;
    }
    field(&catalog.encode_to_vec())?;
    let provider = match rev.provider {
        1 => "S3",
        2 => "OSS",
        _ => return None,
    };
    for x in [
        provider,
        &hex(&rev.scope_sha256),
        &rev.object_key,
        &rev.version_id,
        &rev.size_bytes?.to_string(),
        "iceberg-warehouse",
        data.iceberg_exact_table_root.as_deref()?,
    ] {
        field(x.as_bytes())?;
    }
    field(&ice.encode_to_vec())?;
    field(
        &detail
            .schema_evolution
            .as_ref()
            .map(Message::encode_to_vec)
            .unwrap_or_default(),
    )?;
    field(data.partition_values.len().to_string().as_bytes())?;
    for v in &data.partition_values {
        field(&v.encode_to_vec())?;
    }
    Some(format!("exact-source-v1:{}", hex(&h.finalize())))
}
pub fn owns_complete_input(
    s: &Submission,
    p: &IcebergReadPolicy,
    snapshot: &IcebergSnapshot,
    root: &str,
    catalog_revision: u64,
    catalog_sha256: &[u8; 32],
) -> bool {
    let Some(graph) = Graph::parse(s) else {
        return false;
    };
    let Ok((provider, bucket, root_key)) = crate::managed::format::canonical_root(root) else {
        return false;
    };
    let mut members = std::collections::BTreeMap::new();
    for m in &p.members {
        if m.role == IcebergReadRole::Delete {
            return false;
        }
        if m.role == IcebergReadRole::Data
            && (m.revision.provider != provider
                || !m
                    .revision
                    .object_key
                    .strip_prefix(root_key)
                    .is_some_and(|s| s.starts_with('/'))
                || members
                    .insert(m.revision.object_key.as_str(), &m.revision)
                    .is_some())
        {
            return false;
        }
    }
    if members.is_empty()
        || p.head_revision != snapshot.head_revision
        || p.snapshot_id != snapshot.snapshot_id
    {
        return false;
    }
    let source = format!("{}.{}.{}", p.table.catalog, p.table.schema, p.table.table);
    let snap = snapshot.snapshot_id.to_string();
    if text(&graph.job, "sourceId") != Some(source.as_str())
        || text(&graph.job, "sourceSnapshot") != Some(snap.as_str())
    {
        return false;
    }
    for (page, kind) in graph.pages.iter().zip(&graph.kinds) {
        let Kind::Map(object) = kind else {
            continue;
        };
        let Ok(map) = serde_json::from_slice::<FrozenPage>(&page.document) else {
            return false;
        };
        let [split] = map.splits.as_slice() else {
            return false;
        };
        let Ok(raw) = STANDARD.decode(&split.canonical_split_base64) else {
            return false;
        };
        if raw.len() > 1_048_576
            || STANDARD.encode(&raw) != split.canonical_split_base64
            || hex(&Sha256::digest(&raw)) != split.split_sha256
        {
            return false;
        }
        let Ok(data) = DataSplit::decode(raw.as_slice()) else {
            return false;
        };
        if data.encode_to_vec() != raw
            || data.data_object_id != *object
            || data.data_object_id != data.opaque_location
            || data.source_snapshot != snap
            || data.source_id != source
            || data.connector_id != "iceberg"
            || data.iceberg_exact_table_root.as_deref() != Some(root)
            || original_id(&data).as_deref() != Some(&data.split_id)
            || !data.partition_values.is_empty()
            || data.paimon_exact_table_root.is_some()
            || data.lance_exact_table_root.is_some()
            || data.external_iceberg_read.is_some()
            || data.external_paimon_read.is_some()
        {
            return false;
        }
        let Some(cat) = &data.catalog else {
            return false;
        };
        if cat.catalog_name != p.table.catalog
            || cat.catalog_incarnation_id != p.catalog_incarnation
            || cat.catalog_revision != catalog_revision
            || cat.connector_provider != "iceberg"
            || cat
                .configuration_fingerprint
                .as_ref()
                .is_none_or(|h| h.algorithm != 1 || h.digest.as_slice() != catalog_sha256)
        {
            return false;
        }
        let Some(file) = data.file_detail else {
            return false;
        };
        let Some(Connector::Iceberg(ice)) = file.connector else {
            return false;
        };
        if file.file_format != 1
            || data.length == 0
            || file.schema_descriptor_ref.is_some()
            || file.read_unit.is_some()
            || !file.index_eval_hints.is_empty()
            || !file.required_subfields.is_empty()
            || ice.read_mode != 1
            || ice.content != 0
            || !ice.delete_files.is_empty()
            || u64::try_from(ice.snapshot_id).ok() != Some(snapshot.snapshot_id)
            || ice.data_file_size_bytes != data.length
            || ice.from_snapshot_id != 0
            || ice.to_snapshot_id != 0
        {
            return false;
        }
        let Some(revision) = data.exact_source_revision else {
            return false;
        };
        let Ok((physical, b, key)) = crate::managed::format::canonical_root(&data.opaque_location)
        else {
            return false;
        };
        let Some(m) = members.remove(key) else {
            return false;
        };
        if b != bucket
            || physical != provider
            || revision.provider != m.provider as i32
            || revision.object_key != m.object_key
            || revision.scope_sha256.as_slice() != m.scope_sha256
            || revision.version_id != m.version_id
            || revision.size_bytes != u64::try_from(m.size_bytes).ok()
            || data.start_offset != 0
            || data.length != revision.size_bytes.unwrap_or(0)
        {
            return false;
        }
    }
    members.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        object::{ImmutableObjectRef, ObjectProvider},
        source::acl::{IcebergReadMember, TableIdentity},
    };
    use meta_capability::original_v2::pangrova::protocol::v2::{
        CatalogExecutionBinding, Checksum, ExactObjectRevisionRef, FileSplitDetail,
        IcebergSplitDetail,
    };
    use serde_json::{json, Value};
    fn page(sub: &mut Submission, n: usize, d: &DataSplit) {
        let raw = d.encode_to_vec();
        let mut doc: Value = serde_json::from_slice(&sub.pages[n].document).unwrap();
        doc["splits"] = json!([{"dataObjectId":d.data_object_id,"canonicalSplitBase64":STANDARD.encode(&raw),"splitSha256":hex(&Sha256::digest(&raw))}]);
        sub.pages[n].document = serde_json::to_vec(&doc).unwrap();
    }
    #[test]
    fn committed_bm25_requires_both_original_files_at_their_exact_retained_versions() {
        let (mut s, _, _) = super::super::tests::make();
        let root = "s3://fixture/warehouse/docs";
        let metadata = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [3; 32],
            object_key: "warehouse/docs/metadata/2.json".into(),
            version_id: "m2".into(),
            size_bytes: 91,
            content_sha256: [4; 32],
        };
        let mut policy = IcebergReadPolicy {
            table: TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "db".into(),
                table: "docs".into(),
            },
            catalog_incarnation: "original".into(),
            table_uuid: [1; 16],
            principal: "user".into(),
            authorization_revision: 7,
            direct_roles: vec!["read".into()],
            head_revision: 2,
            metadata_location: format!("s3://fixture/{}", metadata.object_key),
            snapshot_id: 52,
            metadata,
            members: vec![],
            row_filter: None,
            columns: vec![],
        };
        let snap = IcebergSnapshot {
            head_revision: 2,
            snapshot_id: 52,
            head_sha256: [6; 32],
        };
        let catalog = CatalogExecutionBinding {
            catalog_name: "lake".into(),
            catalog_incarnation_id: "original".into(),
            catalog_revision: 3,
            connector_provider: "iceberg".into(),
            configuration_fingerprint: Some(Checksum {
                algorithm: 1,
                digest: vec![9; 32],
            }),
        };
        let mut splits = vec![];
        for n in 0..2 {
            let r = ImmutableObjectRef {
                object_key: format!("warehouse/docs/data/{n}.parquet"),
                version_id: format!("v{n}"),
                size_bytes: 72,
                ..policy.metadata.clone()
            };
            let uri = format!("s3://fixture/{}", r.object_key);
            let mut d = DataSplit {
                connector_id: "iceberg".into(),
                catalog: Some(catalog.clone()),
                source_id: "lake.db.docs".into(),
                source_snapshot: "52".into(),
                data_object_id: uri.clone(),
                opaque_location: uri,
                length: 72,
                iceberg_exact_table_root: Some(root.into()),
                exact_source_revision: Some(ExactObjectRevisionRef {
                    provider: 1,
                    scope_sha256: vec![3; 32],
                    object_key: r.object_key.clone(),
                    version_id: r.version_id.clone(),
                    size_bytes: Some(72),
                }),
                file_detail: Some(FileSplitDetail {
                    file_format: 1,
                    connector: Some(Connector::Iceberg(IcebergSplitDetail {
                        read_mode: 1,
                        snapshot_id: 52,
                        data_file_size_bytes: 72,
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            };
            d.split_id = original_id(&d).unwrap();
            // Produced and round-tripped by the existing JDK17 ExactSourceReadContract.attachIceberg/require.
            let java = ["exact-source-v1:f720fe69156fae683baf2e71ff1711b5a52cb92f550ae1efc2d2428f71b55a25",
                "exact-source-v1:0201aa45838f71f4772aa9d31ca72716f7a52978051f1ff067a535431886376b"];
            assert_eq!(d.split_id,java[n]);
            page(&mut s, n, &d);
            splits.push(d);
            policy.members.push(IcebergReadMember {
                role: IcebergReadRole::Data,
                revision: r,
            });
        }
        let ok = |s: &Submission, p: &IcebergReadPolicy| {
            owns_complete_input(s, p, &snap, root, 3, &[9; 32])
        };
        assert!(ok(&s, &policy));
        let mut duplicate = s.clone();
        page(&mut duplicate, 1, &splits[0]);
        assert!(!ok(&duplicate, &policy));
        let mut omitted = policy.clone();
        omitted.members.push(IcebergReadMember {
            role: IcebergReadRole::Data,
            revision: ImmutableObjectRef {
                object_key: "warehouse/docs/data/extra.parquet".into(),
                ..policy.members[0].revision.clone()
            },
        });
        assert!(!ok(&s, &omitted));
        for change in 0..6 {
            let mut d = splits[1].clone();
            match change {
                0 => d.exact_source_revision.as_mut().unwrap().version_id = "other-version".into(),
                1 => d.exact_source_revision.as_mut().unwrap().scope_sha256 = vec![7; 32],
                2 => d.catalog.as_mut().unwrap().catalog_incarnation_id = "other-deployment".into(),
                3 => {
                    d.catalog
                        .as_mut()
                        .unwrap()
                        .configuration_fingerprint
                        .as_mut()
                        .unwrap()
                        .digest = vec![11; 32]
                }
                4 => {
                    d.start_offset = 1;
                    d.length -= 1;
                }
                _ => d.iceberg_exact_table_root = Some("s3://fixture/warehouse/other".into()),
            }
            d.split_id = original_id(&d).unwrap();
            let mut changed = s.clone();
            page(&mut changed, 1, &d);
            assert!(!ok(&changed, &policy), "changed member {change}");
        }
        let mut stale = splits[1].clone();
        stale.split_id = splits[0].split_id.clone();
        let mut wrong = s.clone();
        page(&mut wrong, 1, &stale);
        assert!(!ok(&wrong, &policy));
        let mut deleted = policy.clone();
        deleted.members[0].role = IcebergReadRole::Delete;
        assert!(!ok(&s, &deleted));
    }
}

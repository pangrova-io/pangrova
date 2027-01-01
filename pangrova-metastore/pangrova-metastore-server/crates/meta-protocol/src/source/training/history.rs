// SPDX-License-Identifier: Apache-2.0
//! Exact private event history retained by a Dataset. A physical snapshot on its own
//! does not establish a CDC stream, checkpoint, publication, or authority to merge.
use super::{Hash, Key, Row};
use crate::source::{event::merge::Selection, publication::hex};
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Purpose {
    Enroll,
    Stage,
    Successor,
    Merge,
}

impl Purpose {
    fn fingerprint(self, key: &Key, manifest: &Hash) -> Hash {
        let domain = match self {
            Self::Enroll => "retained-enroll-v1",
            Self::Stage => "retained-stage-v1",
            Self::Successor => "retained-successor-v1",
            Self::Merge => "retained-merge-v1",
        };
        let mut h = Sha256::new();
        h.update([0xfe]);
        for value in [domain, &key.tenant, &key.catalog, &key.schema, &key.dataset,
            &key.version.to_string(), &hex(manifest)] {
            h.update((value.len() as u32).to_be_bytes());
            h.update(value.as_bytes());
        }
        h.finalize().into()
    }

    /// Derive the operation from the authenticated raw admission, never the request label.
    pub fn original(key: &Key, manifest: &Hash, raw: Hash) -> Option<Self> {
        [Self::Enroll, Self::Stage, Self::Successor, Self::Merge].into_iter().find(|p| {
            (*p == Self::Enroll) == (*manifest == [0; 32]) && p.fingerprint(key, manifest) == raw
        })
    }
}

/// Canonical Dataset version shared by the retained sources and its export artifact.
pub fn dataset_key_digest(key: &Key) -> Option<String> {
    let bytes = serde_json::to_vec(&(&key.tenant, &key.catalog, &key.schema, &key.dataset, key.version)).ok()?;
    Some(hex(&sha256(&bytes)))
}

pub(super) fn original_owner(key: &Key) -> Option<String> {
    Some(format!("training-dataset:{}:generation:0:attempt:dataset-v1", dataset_key_digest(key)?))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Id { tenant_id: String, catalog_name: String, schema_name: String, dataset_name: String }

#[derive(Deserialize)]
struct Version { id: Id, version: u64 }

impl Version {
    fn matches(&self, k: &Key) -> bool {
        self.id.tenant_id == k.tenant && self.id.catalog_name == k.catalog
            && self.id.schema_name == k.schema && self.id.dataset_name == k.dataset && self.version == k.version
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Logical {
    #[serde(flatten)]
    version: Version,
    owner_principal: String,
    source_snapshots: BTreeMap<String, String>,
    definition_json: String,
    definition_sha256: String,
}

#[derive(Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Source {
    id: String, snapshot: String, format: String, uuid: String, location: String, schema_fingerprint: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DocumentHold { source: Source, catalog_sha256: String, read_identity: String, owner: String }

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Definition {
    key: Version, source: Source, pin_owner: String, strategy: String, source_catalog_sha256: String,
    private_singleton_qualification: bool, public_source_vector: bool,
}

#[derive(Deserialize)]
struct Document { logical: Logical, definition: Definition, holds: [DocumentHold; 1] }

#[derive(Deserialize)]
struct Plan { source_event_history: Selector }

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Selector {
    source_id: String, base: Base, exact_scope_sha256: String, commit_fingerprint: String,
    stream: String, checkpoint: String, source: Stream,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Base { version: u64, membership_id: String, manifest_sha256: String, schema_sha256: String }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Stream { provider: String, incarnation: String }

#[derive(Deserialize)]
struct Ledger {
    phase: String, snapshot: Option<Snapshot>, claims: BTreeMap<String, serde::de::IgnoredAny>, released: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Snapshot { manifest_sha256: String, source_read_identity: String, published_at: String }

/// Discriminator only. A live hold must also match the authoritative original head.
pub fn is_history(row: &Row) -> bool {
    matches!(row.holds.as_slice(), [h] if h.lance.is_some())
        && serde_json::from_slice::<Document>(&row.document).is_ok_and(|doc|
            serde_json::from_str::<Plan>(&doc.logical.definition_json).is_ok())
}

pub fn published_manifest(row: &Row) -> Option<Hash> {
    if row.control.stage != 1 { return None; }
    let ledger: Ledger = serde_json::from_slice(&row.control.records).ok()?;
    let digest = ledger.snapshot?.manifest_sha256;
    if digest.len() != 64 || !digest.is_ascii() { return None; }
    let mut manifest = [0; 32];
    for (byte, pair) in manifest.iter_mut().zip(digest.as_bytes().chunks_exact(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    (manifest != [0; 32] && hex(&manifest) == digest).then_some(manifest)
}

fn published(row: &Row, manifest: &Hash, identity: &str, purpose: Purpose) -> bool {
    let enroll = purpose == Purpose::Enroll;
    if row.control.stage != u8::from(!enroll) || (*manifest == [0; 32]) != enroll {
        return false;
    }
    if row.control.records.is_empty() { return enroll; }
    let Ok(ledger) = serde_json::from_slice::<Ledger>(&row.control.records) else { return false };
    if !ledger.claims.is_empty() || !ledger.released.is_empty() { return false; }
    match (enroll, ledger.snapshot) {
        (true, None) => ledger.phase == "ACQUIRING",
        (false, Some(p)) => ledger.phase == "SNAPSHOT" && p.manifest_sha256 == hex(manifest)
            && p.source_read_identity == identity && !p.published_at.is_empty(),
        _ => false,
    }
}

/// Match the typed hold, original immutable definition and current release record.
/// The caller separately selects the original native publication and the exact CDC cut.
pub fn retains(row: &Row, q: &Selection, purpose: Purpose) -> bool {
    if row.id != q.dataset || row.principal != q.principal
        || row.holds.first().and_then(|hold| hold.lance.as_ref()).is_none_or(|lance| lance.owner != q.pin)
    { return false; }
    matches_source(row, &q.source, q.membership, q.manifest, q.schema, q.dataset_manifest, purpose, false, |h| {
        h.commit_fingerprint == hex(&q.fingerprint) && h.stream == q.stream
        && h.checkpoint == format!("stream:{}", crate::source::compaction::uuid(&q.checkpoint))
        && h.source.provider == q.source_provider && h.source.incarnation == q.source_incarnation
    })
}

/// Before publication, the metadata planner needs the declared source to acquire
/// its first pin. No stage, DATA read or merge may use this pre-pin check.
pub fn matches_base(row: &Row, base: &crate::source::event::Head, manifest: Hash, purpose: Purpose) -> bool {
    matches_source(row, &base.source, base.membership, base.manifest.content_sha256,
        base.schema, manifest, purpose, purpose == Purpose::Enroll, |h| h.base.version == base.version())
}

#[allow(clippy::too_many_arguments)]
fn matches_source(row: &Row, source: &crate::source::publication::SourceIdentity, membership: Hash,
    manifest: Hash, schema: Hash, dataset_manifest: Hash, purpose: Purpose, before_pin: bool,
    exact: impl FnOnce(&Selector) -> bool) -> bool {
    let [hold] = row.holds.as_slice() else { return false };
    let Some(lance) = hold.lance.as_ref() else { return false };
    let t = &source.table;
    if row.id.tenant != t.tenant
        || (!before_pin && (row.intent.is_empty() || hold.phase != 3)) || hold.source != format!("{}.{}.{}", t.catalog, t.schema, t.table)
        || hold.ordinary.is_some() || hold.iceberg.is_some() || hold.paimon.is_some()
        || original_owner(&row.id).as_ref() != Some(&lance.owner)
        || lance.physical_id != source.table_id || lance.membership != membership
        || lance.manifest != manifest || lance.schema != schema
        || !matches!(lance.snapshot, 2 | 3) || purpose == Purpose::Merge && lance.snapshot != 2
    { return false; }
    let identity = format!("lance-v1:{}:{}", hex(&membership), hex(&manifest));
    if !published(row, &dataset_manifest, &identity, purpose) { return false; }
    let Ok(Document { logical, definition, holds: [member] }) = serde_json::from_slice(&row.document)
    else { return false };
    let Ok(encoded) = serde_json::to_vec(&member) else { return false };
    if !logical.version.matches(&row.id) || !definition.key.matches(&row.id)
        || logical.owner_principal != row.principal || logical.source_snapshots.len() != 1
        || logical.source_snapshots.get(&hold.source) != Some(&lance.snapshot.to_string())
        || logical.definition_sha256 != hex(&sha256(logical.definition_json.as_bytes()))
        || definition.strategy != "SNAPSHOT" || definition.public_source_vector || definition.private_singleton_qualification
        || definition.source_catalog_sha256 != member.catalog_sha256 || definition.pin_owner != lance.owner
        || definition.source != member.source || member.owner != lance.owner || member.read_identity != identity
        || member.source.id != hold.source || member.source.format != "LANCE" || member.source.uuid != source.table_id
        || member.source.snapshot != lance.snapshot.to_string() || member.source.location != source.dataset_uri
        || member.source.schema_fingerprint != hex(&schema) || sha256(&encoded) != hold.identity
    { return false; }
    let Ok(Plan { source_event_history: h }) = serde_json::from_str(&logical.definition_json) else { return false };
    (h.source_id == hold.source && h.base.version == lance.snapshot && h.base.membership_id == hex(&membership)
        && h.base.manifest_sha256 == hex(&manifest) && h.base.schema_sha256 == hex(&schema)
        && h.exact_scope_sha256 == hex(&source.exact_storage_scope_sha256)) && exact(&h)
}

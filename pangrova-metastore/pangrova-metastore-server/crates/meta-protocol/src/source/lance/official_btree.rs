// SPDX-License-Identifier: Apache-2.0
//! Evidence for the original, single-segment OSS Lance B-tree workflow.
//! Matching these wire shapes is not authority to issue, write, publish, read or delete.
//! Every argument representing an original is selected separately from the real Meta cut.
use crate::{
    index::Hash,
    object::{ImmutableObjectRef, ObjectProvider},
    source::publication::{DdlExecutionOwner, SourceIdentity},
};
use meta_capability::original_v2::pangrova::protocol::v2::{
    Checksum, LanceReadObjectReceipt, LanceScalarIndexObserveRequest as Observe,
    LanceScalarIndexObserveResult as Observed, LanceScalarIndexPrepareRequest as Prepare,
    LanceScalarIndexPrepareResult as Prepared, WorkerExecutionIdentity,
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
pub mod claim;
pub mod input;
pub mod logical;
pub mod schema;
const MAX_META: usize = 8 * 1024 * 1024;
const MAX_WIRE: usize = 16 * 1024 * 1024;
const MAX_INDEX: u64 = 64 * 1024 * 1024;
const MAX_MEMBERS: usize = 256;
fn hex(v: &[u8]) -> String {
    v.iter().map(|b| format!("{b:02x}")).collect()
}
fn digest(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}
fn canonical<M: Message + Default>(bytes: &[u8]) -> Option<M> {
    if bytes.is_empty() || bytes.len() > MAX_WIRE {
        return None;
    }
    let m = M::decode(bytes).ok()?;
    (m.encode_to_vec() == bytes).then_some(m)
}
fn hash(c: &Option<Checksum>) -> Option<Hash> {
    let c = c.as_ref()?;
    let h: Hash = c.digest.as_slice().try_into().ok()?;
    (c.algorithm == 1 && h != [0; 32]).then_some(h)
}
fn uuid(text: &str) -> bool {
    let b = text.as_bytes();
    b.len() == 36
        && b.iter().enumerate().all(|(i, x)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *x == b'-'
            } else {
                x.is_ascii_digit() || (b'a'..=b'f').contains(x)
            }
        })
        && b.iter().any(|x| x.is_ascii_hexdigit() && *x != b'0')
}
pub struct Issuance<'a> {
    pub source: &'a SourceIdentity,
    pub catalog_fingerprint: Hash,
    pub owner: &'a DdlExecutionOwner,
    pub principal: &'a str,
    pub field_id: i32,
    pub index_name: &'a str,
    pub version: u64,
    pub rows: u64,
    pub schema: Hash,
    pub fingerprint: Hash,
    pub complete_members: Hash,
    pub base_revision: u64,
    pub origin_catalog_revision: u64,
    pub before_payload: Hash,
    pub target_payload: Hash,
    pub source_bytes: u64,
    pub index_bytes: u64,
    pub max_members: u32,
    pub metadata_bytes: u64,
    pub manifest_path: &'a str,
    pub manifest: &'a ImmutableObjectRef,
    pub data: &'a BTreeMap<String, ImmutableObjectRef>,
    pub builder: &'a str,
    pub builder_identity: &'a WorkerExecutionIdentity,
    pub epoch: u64,
    pub absolute_deadline_ms: u64,
}
fn exact(
    source: &SourceIdentity,
    receipt: &LanceReadObjectReceipt,
    expected: &ImmutableObjectRef,
) -> bool {
    let Some(r) = receipt.revision.as_ref() else {
        return false;
    };
    source.provider() == ObjectProvider::Oss
        && expected.provider == ObjectProvider::Oss
        && r.provider == 2
        && r.scope_sha256.as_slice() == source.exact_storage_scope_sha256
        && r.scope_sha256.as_slice() == expected.scope_sha256
        && source
            .source_object_key(&receipt.relative_path)
            .is_ok_and(|k| k == r.object_key && k == expected.object_key)
        && r.version_id == expected.version_id
        && !r.version_id.is_empty()
        && r.size_bytes == u64::try_from(expected.size_bytes).ok()
        && r.size_bytes.is_some_and(|v| v > 0)
        && hash(&receipt.content_sha256) == Some(expected.content_sha256)
}
impl Issuance<'_> {
    fn proposal(&self) -> Option<String> {
        let s = self.source;
        if self.before_payload == [0; 32]
            || self.target_payload == [0; 32]
            || self.target_payload == self.before_payload
            || self.base_revision == 0
        {
            return None;
        }
        let mut h = Sha256::new();
        for v in [
            "pangrova-lance-scalar-index-proposal-v1",
            &self.owner.execution_id,
            self.principal,
            &s.table.catalog,
            &s.deployment_incarnation,
            &s.deployment_revision.to_string(),
            &s.table.tenant,
            &s.table.schema,
            &s.table.table,
            &s.table_id,
            &s.dataset_uri,
            &s.generation.to_string(),
            &self.base_revision.to_string(),
            &self.version.to_string(),
            &self.rows.to_string(),
            &hex(&self.fingerprint),
            &self.origin_catalog_revision.to_string(),
            "V2",
            &self.manifest.size_bytes.to_string(),
            &hex(&s.exact_storage_scope_sha256),
            &self.manifest.version_id,
            &hex(&self.manifest.content_sha256),
            &hex(&self.complete_members),
            &self.data.len().to_string(),
            &hex(&self.before_payload),
            &hex(&self.target_payload),
            &hex(&self.schema),
            &self.field_id.to_string(),
            "id",
            self.index_name,
            "BTREE",
            &self.source_bytes.to_string(),
            &self.index_bytes.to_string(),
            &self.max_members.to_string(),
            &self.metadata_bytes.to_string(),
        ] {
            frame(&mut h, v);
        }
        Some(hex(&h.finalize()))
    }
    /// Verify real prior positive membership and exact enrolled original builder against the wire
    /// before a reservation may be considered. SQL/ACL/placement/lease are separate preconditions.
    pub fn prepare(&self, raw: &[u8]) -> Option<Prepare> {
        let x: Prepare = canonical(raw)?;
        let c = x.catalog.as_ref()?;
        let src = x.accepted_source.as_ref()?;
        let receipts = x.exact_receipts.as_ref()?;
        let sec = x.security.as_ref()?;
        let owner = x.execution_owner.as_ref()?;
        let worker = x.target_worker.as_ref()?;
        let s = self.source;
        if s.provider() != ObjectProvider::Oss
            || c.catalog_name != s.table.catalog
            || c.connector_provider != "lance"
            || c.catalog_incarnation_id != s.deployment_incarnation
            || c.catalog_revision != s.deployment_revision
            || hash(&c.configuration_fingerprint) != Some(self.catalog_fingerprint)
            || src.catalog.as_ref() != Some(c)
            || sec.tenant_id != s.table.tenant
            || sec.principal != self.principal
            || x.execution_id != self.owner.execution_id
            || owner.owner_id != self.owner.owner_id
            || owner.owner_incarnation != self.owner.owner_incarnation
            || owner.fencing_token != self.owner.fence as u64
            || self.owner.fence <= 0
            || self.owner.coordinator_certificate_sha256 == [0; 32]
            || self.owner.coordinator_enrollment_revision == 0
            || self.epoch == 0
            || x.control_epoch != self.epoch
            || self.absolute_deadline_ms == 0
            || x.deadline_epoch_ms != self.absolute_deadline_ms
            || x.target_worker_id != self.builder
            || worker != self.builder_identity
            || !uuid(&worker.admission_domain_id)
            || !uuid(&worker.incarnation_id)
            || x.kind != 1
            || x.field_name != "id"
            || x.stable_field_id != self.field_id
            || self.field_id < 0
            || x.index_name != self.index_name
            || x.index_name.trim().is_empty()
            || x.expected_rows != self.rows
            || self.rows == 0
            || x.source_read_budget_bytes != self.source_bytes
            || x.index_write_budget_bytes != self.index_bytes
            || x.maximum_index_members != self.max_members
            || x.metadata_budget_bytes != self.metadata_bytes
            || x.source_read_budget_bytes == 0
            || x.metadata_budget_bytes == 0
            || x.metadata_budget_bytes > MAX_META as u64
            || !(1..=MAX_INDEX).contains(&x.index_write_budget_bytes)
            || !(1..=MAX_MEMBERS as u32).contains(&x.maximum_index_members)
            || !uuid(&x.index_uuid)
            || !uuid(&x.transaction_uuid)
            || x.index_uuid == x.transaction_uuid
            || x.timestamp_epoch_nanos == 0
            || x.proposal_fingerprint.len() != 64
            || !x
                .proposal_fingerprint
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !x.second_segment_uuid.is_empty()
            || !x.sdk_fragments.is_empty()
            || x.sdk_residual_fragment.is_some()
            || src.tenant_id != s.table.tenant
            || src.table_id != s.table_id
            || src.table_generation != s.generation
            || src.dataset_uri != s.dataset_uri
            || src.version != self.version
            || self.version == 0
            || src.membership_id != hex(&self.fingerprint)
            || src.naming_scheme != "V2"
            || src.closure_profile != 0
            || src.accepted_origin_catalog_revision != self.origin_catalog_revision
            || src.accepted_origin_catalog_revision == 0
            || src.accepted_origin_catalog_revision > c.catalog_revision
            || src.exact_revision_scope_sha256.as_slice() != s.exact_storage_scope_sha256
            || src.manifest_relative_path != self.manifest_path
            || src.size_bytes != u64::try_from(self.manifest.size_bytes).ok()?
            || hash(&src.manifest_sha256) != Some(self.manifest.content_sha256)
            || hash(&src.physical_schema_sha256) != Some(self.schema)
            || receipts.closure_profile != 0
            || receipts.extent_root.is_some()
            || !receipts.physical_projection.is_empty()
            || hash(&receipts.complete_membership_sha256) != Some(self.complete_members)
            || hash(&receipts.selected_membership_sha256) != Some(self.complete_members)
            || self.data.is_empty()
            || self.data.len() > MAX_MEMBERS
            || receipts.complete_data_objects != self.data.len() as u64
            || receipts.objects.len() != self.data.len()
        {
            return None;
        }
        let manifest = receipts.manifest.as_ref()?;
        if manifest.relative_path != self.manifest_path || !exact(s, manifest, self.manifest) {
            return None;
        }
        let mut seen = BTreeSet::new();
        let mut bytes = u64::try_from(self.manifest.size_bytes).ok()?;
        for f in &receipts.objects {
            let r = self.data.get(&f.relative_path)?;
            if !f.relative_path.starts_with("data/")
                || !seen.insert(&f.relative_path)
                || !exact(s, f, r)
            {
                return None;
            }
            bytes = bytes.checked_add(u64::try_from(r.size_bytes).ok()?)?;
        }
        let expected = self.proposal()?;
        (bytes <= x.source_read_budget_bytes
            && x.proposal_fingerprint == expected
            && x.index_uuid == id("pangrova-lance-scalar-index-uuid-v1", &expected)
            && x.transaction_uuid == id("pangrova-lance-scalar-index-transaction-v1", &expected)
            && membership(s, self.data)? == self.complete_members)
            .then_some(x)
    }
}
/// Read-only, actual joined original build and the independently observed exact output versions.
pub struct Transcript {
    pub request: Hash,
    pub prepare: Hash,
    pub observation: Hash,
    pub observed: Hash,
    pub builder: String,
    pub observer: String,
    pub manifest: ImmutableObjectRef,
    pub transaction: ImmutableObjectRef,
    pub segment_members: Vec<(String, ImmutableObjectRef)>,
}
fn frame(h: &mut Sha256, s: &str) {
    h.update((s.len() as u32).to_be_bytes());
    h.update(s.as_bytes());
}
fn id(domain: &str, fingerprint: &str) -> String {
    let mut h = Sha256::new();
    frame(&mut h, domain);
    frame(&mut h, fingerprint);
    let mut b: [u8; 32] = h.finalize().into();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    crate::source::compaction::uuid((&b[..16]).try_into().expect("fixed 16 byte UUID"))
}
pub(super) fn membership(s: &SourceIdentity, objects: &BTreeMap<String, ImmutableObjectRef>) -> Option<Hash> {
    let mut h = Sha256::new();
    frame(&mut h, "pangrova-catalog-object-members-v1");
    frame(&mut h, &hex(&s.exact_storage_scope_sha256));
    frame(&mut h, &s.dataset_uri);
    for (relative, o) in objects {
        if o.provider != ObjectProvider::Oss
            || o.scope_sha256 != s.exact_storage_scope_sha256
            || s.source_object_key(relative).ok()? != o.object_key
            || o.content_sha256 == [0; 32]
            || o.size_bytes <= 0
            || o.version_id.trim().is_empty()
            || o.version_id == "null"
        {
            return None;
        }
        frame(&mut h, &format!("{}/{}", s.dataset_uri, relative));
        frame(&mut h, &o.version_id);
        h.update(o.size_bytes.to_be_bytes());
        h.update(o.content_sha256);
    }
    Some(h.finalize().into())
}
impl Issuance<'_> {
    fn prepared(&self, request: &[u8], x: &Prepare, prepared: &[u8]) -> Option<Prepared> {
        let b: Prepared = canonical(prepared)?;
        if !b.sdk_joined
            || b.proposal_fingerprint != x.proposal_fingerprint
            || hash(&b.prepare_request_sha256) != Some(digest(request))
            || b.index_uuid != x.index_uuid
            || b.transaction_uuid != x.transaction_uuid
            || b.stable_field_id != x.stable_field_id
            || b.indexed_rows != self.rows
            || b.manifest_bytes.is_empty()
            || b.transaction_bytes.is_empty()
            || b.manifest_bytes
                .len()
                .checked_add(b.transaction_bytes.len())?
                > self.metadata_bytes as usize
            || hash(&b.manifest_sha256) != Some(digest(&b.manifest_bytes))
            || hash(&b.transaction_sha256) != Some(digest(&b.transaction_bytes))
            || !b.sdk_segments.is_empty()
            || b.index_members.is_empty()
            || b.index_members.len() > self.max_members as usize
        {
            return None;
        }
        let directory = format!("_indices/{}/", x.index_uuid);
        let mut last = "";
        let mut bytes = 0u64;
        for member in &b.index_members {
            let path = member.relative_path.as_str();
            if path <= last
                || !path
                    .strip_prefix(&directory)
                    .is_some_and(|n| !n.is_empty() && !n.contains('/'))
                || member.size_bytes == 0
                || hash(&member.content_sha256).is_none()
                || self.source.source_object_key(path).is_err()
            {
                return None;
            }
            bytes = bytes.checked_add(member.size_bytes)?;
            last = path;
        }
        (bytes <= self.index_bytes).then_some(b)
    }
    /// `verified` is reconstructed from original distinct START/ACK/verified slots by the caller.
    /// `observer` and its enrolled identity must likewise be selected independently, never inferred
    /// from a request supplied by the builder. The transcript does not adopt the output.
    fn observation(
        &self,
        request: &[u8],
        prepared: &[u8],
        observation: &[u8],
        observer: &str,
        identity: &WorkerExecutionIdentity,
        observer_epoch: u64,
        observer_deadline: u64,
        read_budget: u64,
        verified: &BTreeMap<String, ImmutableObjectRef>,
    ) -> Option<CheckedObservation> {
        let x = self.prepare(request)?;
        let b = self.prepared(request, &x, prepared)?;
        let o: Observe = canonical(observation)?;
        if o.original.as_ref() != Some(&x)
            || hash(&o.prepare_response_sha256) != Some(digest(prepared))
            || o.observer_worker_id != observer
            || observer == self.builder
            || o.observer_worker.as_ref() != Some(identity)
            || identity == self.builder_identity
            || !uuid(&identity.incarnation_id)
            || !uuid(&identity.admission_domain_id)
            || o.execution_owner != x.execution_owner
            || observer_epoch == 0
            || o.control_epoch != observer_epoch
            || observer_deadline == 0
            || o.deadline_epoch_ms != observer_deadline
            || read_budget == 0
            || o.object_read_budget_bytes != read_budget
            || !o.sdk_segments.is_empty()
            || o.index_members.len() != b.index_members.len()
            || verified.len() != b.index_members.len().checked_add(2)?
        {
            return None;
        }
        let man = o.manifest.as_ref()?;
        let txn = o.transaction.as_ref()?;
        if man.relative_path != format!("_pangrova/prepared/{}.manifest", x.proposal_fingerprint)
            || txn.relative_path
                != format!("_transactions/{}-{}.txn", self.version, x.transaction_uuid)
        {
            return None;
        }
        let mr = verified.get(&man.relative_path)?;
        let tr = verified.get(&txn.relative_path)?;
        if !exact(self.source, man, mr)
            || !exact(self.source, txn, tr)
            || mr.content_sha256 != digest(&b.manifest_bytes)
            || mr.size_bytes as usize != b.manifest_bytes.len()
            || tr.content_sha256 != digest(&b.transaction_bytes)
            || tr.size_bytes as usize != b.transaction_bytes.len()
        {
            return None;
        }
        let mut all = self.data.clone();
        let mut objects = Vec::new();
        let mut total = 0u64;
        let mut last = "";
        let directory = format!("_indices/{}/", x.index_uuid);
        for (member, read) in b.index_members.iter().zip(&o.index_members) {
            let path = member.relative_path.as_str();
            let data = verified.get(path)?;
            if path <= last
                || !path
                    .strip_prefix(&directory)
                    .is_some_and(|n| !n.is_empty() && !n.contains('/'))
                || read.relative_path != path
                || !exact(self.source, read, data)
                || member.size_bytes != u64::try_from(data.size_bytes).ok()?
                || hash(&member.content_sha256) != Some(data.content_sha256)
                || all.insert(path.to_string(), data.clone()).is_some()
            {
                return None;
            }
            total = total.checked_add(member.size_bytes)?;
            last = path;
            objects.push((path.to_string(), data.clone()));
        }
        // Match the original Java observation budget: the observer reopens the complete prior
        // manifest + data + every exact new physical output, not only this one index file.
        let required = self
            .data
            .values()
            .chain(verified.values())
            .try_fold(u64::try_from(self.manifest.size_bytes).ok()?, |sum, r| {
                sum.checked_add(u64::try_from(r.size_bytes).ok()?)
            })?;
        let maximum = self
            .source_bytes
            .checked_add(self.index_bytes)?
            .checked_add(self.metadata_bytes)?;
        if !(required..=maximum).contains(&read_budget) || total > self.index_bytes {
            return None;
        }
        Some(CheckedObservation {
            request: x,
            observation: o,
            membership: membership(self.source, &all)?,
            members: objects,
            manifest: mr.clone(),
            transaction: tr.clone(),
        })
    }
    /// `verified` is reconstructed from original distinct START/ACK/verified slots by the caller.
    /// `observer` and its enrolled identity must likewise be selected independently, never inferred
    /// from a request supplied by the builder. The transcript does not adopt the output.
    pub fn joined(
        &self,
        request: &[u8],
        prepared: &[u8],
        observation: &[u8],
        observed: &[u8],
        observer: &str,
        identity: &WorkerExecutionIdentity,
        observer_epoch: u64,
        observer_deadline: u64,
        read_budget: u64,
        verified: &BTreeMap<String, ImmutableObjectRef>,
    ) -> Option<Transcript> {
        let verified = self.observation(
            request,
            prepared,
            observation,
            observer,
            identity,
            observer_epoch,
            observer_deadline,
            read_budget,
            verified,
        )?;
        let x = verified.request;
        let o = verified.observation;
        let man = o.manifest.as_ref()?;
        let txn = o.transaction.as_ref()?;
        let src = x.exact_receipts.as_ref()?;
        let y: Observed = canonical(observed)?;
        if !y.sdk_joined
            || !y.complete_coverage
            || y.proposal_fingerprint != x.proposal_fingerprint
            || hash(&y.observe_request_sha256) != Some(digest(observation))
            || hash(&y.prepare_response_sha256) != Some(digest(prepared))
            || y.index_uuid != x.index_uuid
            || y.transaction_uuid != x.transaction_uuid
            || y.field_name != x.field_name
            || y.index_name != x.index_name
            || y.kind != x.kind
            || y.stable_field_id != x.stable_field_id
            || y.indexed_rows != self.rows
            || y.manifest_sha256 != man.content_sha256
            || y.transaction_sha256 != txn.content_sha256
            || y.original_data_members != src.objects
            || y.index_members != o.index_members
            || y.sdk_roster_sha256.is_some()
            || y.residual_coverage_sha256.is_some()
            || hash(&y.complete_membership_sha256) != Some(verified.membership)
        {
            return None;
        }
        Some(Transcript {
            request: digest(request),
            prepare: digest(prepared),
            observation: digest(observation),
            observed: digest(observed),
            builder: x.target_worker_id,
            observer: observer.into(),
            manifest: verified.manifest,
            transaction: verified.transaction,
            segment_members: verified.members,
        })
    }
}

struct CheckedObservation {
    request: Prepare,
    observation: Observe,
    membership: Hash,
    members: Vec<(String, ImmutableObjectRef)>,
    manifest: ImmutableObjectRef,
    transaction: ImmutableObjectRef,
}

#[cfg(test)]
mod tests;

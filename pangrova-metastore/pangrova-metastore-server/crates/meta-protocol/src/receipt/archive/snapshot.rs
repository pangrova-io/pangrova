//! Prepublication check for one incoming canonical snapshot: every exact hot
//! operation is absent from its selected immutable archive root. The physical
//! original authorized reader is used outside deterministic Raft Apply. A
//! result is process-local proof bound to exact manifest/content, not a grant,
//! wire assertion, second receipt authority or replacement for full retention.
use super::*;
use super::{
    index::{
        traversal::read_original_path, OriginalReadUse, WitnessProofBuilder, WitnessProofSource,
        WitnessedArchiveReader,
    },
    retention::ArchiveRetentionPolicy,
    transfer::ArchiveTransferState,
};
#[cfg(test)]
use crate::index::pages::OriginalIndexReader;
use crate::index::pages::{PathReadLimits, MAX_PAGE_BYTES};
use crate::{
    command::MetaScopeRoute,
    snapshot::{read_snapshot, SnapshotFamily, SnapshotLimits, SnapshotManifest},
    state::{self, ReceiptBudget, RelativeValue},
    storage::PersistedLogId,
};
use std::{
    collections::BTreeMap,
    io::{self, Read, Seek, SeekFrom},
};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}
fn invalid(s: &'static str) -> io::Error {
    err(s)
}
/// Implemented only by the existing authenticated original provider owner.
/// The caller must verify current scope permission and original immutable
/// namespace for every read, including deadline/authorization after I/O.
pub trait AuthorizedSnapshotArchiveReader: WitnessedArchiveReader {
    fn require_current_scope(
        &mut self,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        manifest_sha256: Hash,
        applied: PersistedLogId,
    ) -> Result<(), CodecError>;
}
#[derive(Clone, Copy, Debug)]
pub struct SnapshotArchiveBudget {
    pub max_scopes: usize,
    pub max_hot_records: u64,
    pub max_hot_bytes: u64,
    pub max_page_reads: u64,
    pub max_page_bytes: u64,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ArchiveProofUsage {
    pub scopes: u64,
    pub hot_records: u64,
    pub hot_bytes: u64,
    pub page_reads: u64,
    pub page_bytes: u64,
}
#[derive(Debug)]
pub struct VerifiedSnapshotArchive {
    manifest_sha256: Hash,
    manifest: SnapshotManifest,
    scope_roster_sha256: Hash,
    usage: ArchiveProofUsage,
    activation_scopes: Vec<(MetaScopeRoute, ArchiveRoot)>,
    coverage_scopes: Vec<(
        ArchiveTransferState,
        ArchiveLimits,
        Option<super::index::coverage::CompletedCoverage>,
        Hash,
    )>,
}
impl VerifiedSnapshotArchive {
    /// Binder for the one selected generation's actual activation transaction.
    /// Exact content digest and full applied identity are in this manifest.
    /// Never serialize/restore this process-local verification as client proof.
    fn require_manifest(&self, raw: &[u8], limits: SnapshotLimits) -> Result<(), CodecError> {
        if sha(raw) != self.manifest_sha256
            || SnapshotManifest::decode(raw, limits)? != self.manifest
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Consume exactly once immediately before the actual selector transaction.
    /// The sole owner additionally fences the original current authorization
    /// revision in that transaction; successful role observation is no grant.
    pub fn consume_for_selector(
        self,
        raw: &[u8],
        limits: SnapshotLimits,
        provider: &mut impl AuthorizedSnapshotArchiveReader,
    ) -> Result<ArchiveProofUsage, CodecError> {
        self.require_manifest(raw, limits)?;
        for (route, root) in &self.activation_scopes {
            provider.require_current_scope(
                route,
                root,
                self.manifest_sha256,
                self.manifest.last_applied.ok_or(CodecError::Inconsistent)?,
            )?;
        }
        Ok(self.usage)
    }
    /// Exact ordered current role-grant roster, not a caller-selected subset.
    pub fn require_route_roster<'a>(
        &self,
        routes: impl IntoIterator<Item = &'a MetaScopeRoute>,
    ) -> Result<(), CodecError> {
        if !self
            .activation_scopes
            .iter()
            .map(|(route, _)| route)
            .eq(routes)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Verify every original reachable cold page and receipt object with the
    /// same exact immutable namespace and current authorized actor. Global
    /// budgets include hot path reads already spent; no partial result grants
    /// recovery. Larger archives require a separately durable complete cursor
    /// proof pinned to exact original root/transfer/horizon before use.
    pub fn verify_reachable_retention<
        P: AuthorizedSnapshotArchiveReader + super::index::coverage::OriginalCoverageReader,
    >(
        &mut self,
        provider: &mut P,
        required: crate::command::InstantValue,
        clock: crate::command::InstantValue,
        budget: super::index::coverage::CoverageBudget,
        sample: &mut impl FnMut() -> Result<crate::command::InstantValue, CodecError>,
    ) -> Result<Option<crate::command::InstantValue>, CodecError> {
        self.verify_reachable(provider, required, clock, budget, sample, None)
    }
    pub fn verify_captured_reachable_retention<
        P: AuthorizedSnapshotArchiveReader + super::index::coverage::OriginalCoverageReader,
    >(
        &mut self,
        provider: &mut P,
        required: crate::command::InstantValue,
        clock: crate::command::InstantValue,
        budget: super::index::coverage::CoverageBudget,
        sample: &mut impl FnMut() -> Result<crate::command::InstantValue, CodecError>,
        captured: &super::roster::CapturedArchiveRoster,
    ) -> Result<Option<crate::command::InstantValue>, CodecError> {
        captured.require_capture(
            self.manifest.last_applied.ok_or(CodecError::Inconsistent)?,
            &self.manifest.cluster_incarnation,
            &self.manifest.group_id,
        )?;
        self.require_route_roster(captured.scopes.iter().map(|s| &s.route))?;
        self.verify_reachable(provider, required, clock, budget, sample, Some(captured))
    }
    fn verify_reachable<
        P: AuthorizedSnapshotArchiveReader + super::index::coverage::OriginalCoverageReader,
    >(
        &mut self,
        provider: &mut P,
        required: crate::command::InstantValue,
        clock: crate::command::InstantValue,
        budget: super::index::coverage::CoverageBudget,
        sample: &mut impl FnMut() -> Result<crate::command::InstantValue, CodecError>,
        captured: Option<&super::roster::CapturedArchiveRoster>,
    ) -> Result<Option<crate::command::InstantValue>, CodecError> {
        use super::index::coverage::{CoverageBudget, CoverageCursor, CoverageStep};
        required.validate()?;
        clock.validate()?;
        if required <= clock || self.coverage_scopes.len() != self.activation_scopes.len() {
            return Err(CodecError::Inconsistent);
        }
        let mut minimum: Option<crate::command::InstantValue> = None;
        let mut remaining_pages = budget
            .max_pages
            .checked_sub(usize::try_from(self.usage.page_reads).map_err(|_| CodecError::Bounds)?)
            .ok_or(CodecError::Bounds)?;
        let mut remaining_bytes = budget
            .max_page_bytes
            .checked_sub(self.usage.page_bytes)
            .ok_or(CodecError::Bounds)?;
        let mut remaining_calls = budget.max_retention_calls;
        let mut remaining_receipts = budget.max_logical_receipt_bytes;
        for ((route, root), (transfer, limits, durable, policy_hash)) in
            self.activation_scopes.iter().zip(&self.coverage_scopes)
        {
            let scope = captured.map(|c| c.scope(&route.scope_id)).transpose()?;
            if scope.is_some_and(|s| {
                s.route != *route
                    || s.root != *root
                    || s.transfer != *transfer
                    || s.limits != *limits
                    || s.coverage != *durable
                    || s.policy_raw_sha256 != *policy_hash
            }) || scope.is_none() && !transfer.active.is_idle()
            {
                return Err(CodecError::Inconsistent);
            }
            provider.require_current_scope(
                route,
                root,
                self.manifest_sha256,
                self.manifest.last_applied.ok_or(CodecError::Inconsistent)?,
            )?;
            if let Some(s) =
                scope.filter(|s| s.mode == super::roster::CapturedArchiveMode::KnownReceiptCustody)
            {
                let sequence = s
                    .transfer
                    .active
                    .receipt()
                    .ok_or(CodecError::Inconsistent)?
                    .sequence;
                for (kind, object) in s.known_custody_objects()? {
                    let bytes = u64::try_from(object.size_bytes).map_err(|_| CodecError::Bounds)?;
                    remaining_receipts = remaining_receipts
                        .checked_sub(bytes)
                        .ok_or(CodecError::Bounds)?;
                    remaining_calls = remaining_calls.checked_sub(1).ok_or(CodecError::Bounds)?;
                    let data = provider.read_known_custody(s, sequence, kind, &object)?;
                    let evidence = provider
                        .fixed_retention_known_custody(s, sequence, kind, &object, required)?;
                    let now = sample()?;
                    if now < clock || now >= required || evidence.observed_at < clock {
                        return Err(CodecError::Inconsistent);
                    }
                    let retained = s.verify_custody_readback(
                        sequence, kind, &object, &data, &evidence, required, now,
                    )?;
                    minimum = Some(minimum.map_or(retained, |v| v.min(retained)));
                }
            }
            if root.count == 0 {
                continue;
            }
            // A compact, actual consensus-selected completed proof was part of the
            // verified immutable artifact. Requalify current scope independently;
            // prior WORM facts are not live actor permission.
            if let Some(c) = durable.as_ref().filter(|_| scope.is_some()) {
                let now = sample()?;
                if let Ok(retained) = c.require_selected(
                    route,
                    root,
                    transfer,
                    *policy_hash,
                    self.manifest.last_applied.ok_or(CodecError::Inconsistent)?,
                    required,
                    now,
                    *limits,
                ) {
                    if now < clock || now >= required {
                        return Err(CodecError::Inconsistent);
                    }
                    minimum = Some(minimum.map_or(retained, |v| v.min(retained)));
                    provider.require_current_scope(
                        route,
                        root,
                        self.manifest_sha256,
                        self.manifest.last_applied.ok_or(CodecError::Inconsistent)?,
                    )?;
                    continue;
                }
            }
            if root.count > u64::try_from(remaining_pages).map_err(|_| CodecError::Bounds)? {
                return Err(CodecError::Bounds);
            }
            let cursor = if let Some(s) = scope {
                CoverageCursor::begin_captured(s, required)?
            } else {
                CoverageCursor::begin(root, transfer, required, *limits)?
            };
            let result = cursor.step(
                root,
                transfer,
                provider,
                clock,
                *limits,
                CoverageBudget {
                    max_pages: remaining_pages,
                    max_page_bytes: remaining_bytes,
                    max_retention_calls: remaining_calls,
                    max_logical_receipt_bytes: remaining_receipts,
                },
                sample,
            )?;
            let CoverageStep::Complete { coverage, usage } = result else {
                return Err(CodecError::Bounds);
            };
            if coverage.exact_count() != root.count || coverage.minimum() < required {
                return Err(CodecError::Inconsistent);
            }
            minimum = Some(minimum.map_or(coverage.minimum(), |v| v.min(coverage.minimum())));
            remaining_pages = remaining_pages
                .checked_sub(usage.pages_read)
                .ok_or(CodecError::Bounds)?;
            remaining_bytes = remaining_bytes
                .checked_sub(usage.page_bytes)
                .ok_or(CodecError::Bounds)?;
            remaining_calls = remaining_calls
                .checked_sub(usage.retention_calls)
                .ok_or(CodecError::Bounds)?;
            remaining_receipts = remaining_receipts
                .checked_sub(usage.logical_receipt_bytes)
                .ok_or(CodecError::Bounds)?;
            self.usage.page_reads = self
                .usage
                .page_reads
                .checked_add(u64::try_from(usage.pages_read).map_err(|_| CodecError::Bounds)?)
                .ok_or(CodecError::Bounds)?;
            self.usage.page_bytes = self
                .usage
                .page_bytes
                .checked_add(usage.page_bytes)
                .ok_or(CodecError::Bounds)?;
            provider.require_current_scope(
                route,
                root,
                self.manifest_sha256,
                self.manifest.last_applied.ok_or(CodecError::Inconsistent)?,
            )?;
        }
        Ok(minimum)
    }
    pub fn scope_roster_sha256(&self) -> Hash {
        self.scope_roster_sha256
    }
    pub fn usage(&self) -> ArchiveProofUsage {
        self.usage
    }
}
#[derive(Default)]
struct Scope {
    route: Option<MetaScopeRoute>,
    budget: Option<ReceiptBudget>,
    policy: Option<ArchiveRetentionPolicy>,
    root: Option<ArchiveRoot>,
    transfer: Option<ArchiveTransferState>,
    coverage: Option<super::index::coverage::CompletedCoverage>,
    progress: Option<super::index::coverage::CoverageProgress>,
    policy_hash: Option<Hash>,
    count: u64,
    bytes: u64,
}
fn assign<T>(dst: &mut Option<T>, v: T) -> io::Result<()> {
    if dst.replace(v).is_some() {
        return Err(invalid("duplicate archive scope fact"));
    }
    Ok(())
}
fn get<'a>(
    map: &'a mut BTreeMap<Vec<u8>, Scope>,
    scope: &[u8],
    limit: usize,
) -> io::Result<&'a mut Scope> {
    if !map.contains_key(scope) && map.len() >= limit {
        return Err(invalid("snapshot archive scope capacity"));
    }
    Ok(map.entry(scope.to_vec()).or_default())
}
fn record(
    f: SnapshotFamily,
    k: &[u8],
    v: &[u8],
    applied: Option<PersistedLogId>,
    max_receipt: usize,
    max_anchors: usize,
) -> Result<state::ValidatedRelativeRecord, CodecError> {
    let r = state::validate_relative_record(
        f == SnapshotFamily::Auxiliary,
        k,
        v,
        max_receipt,
        max_anchors,
    )?;
    if applied.is_none_or(|id| r.revision > id.index) {
        return Err(CodecError::Inconsistent);
    }
    Ok(r)
}
struct ChargedReader<'a, R> {
    inner: &'a mut R,
    budget: SnapshotArchiveBudget,
    usage: &'a mut ArchiveProofUsage,
}
impl<R: WitnessedArchiveReader> WitnessedArchiveReader for ChargedReader<'_, R> {
    fn new_witness(
        &mut self,
        root: Hash,
        budget: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        self.inner.new_witness(root, budget)
    }
    fn read_exact(
        &mut self,
        o: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        if !matches!(usage,OriginalReadUse::Range{offset:0,length} if length==o.size_bytes as u64) {
            return Err(CodecError::Inconsistent);
        }
        let bytes = u64::try_from(o.size_bytes).map_err(|_| CodecError::Bounds)?;
        let reads = self
            .usage
            .page_reads
            .checked_add(1)
            .ok_or(CodecError::Bounds)?;
        let total = self
            .usage
            .page_bytes
            .checked_add(bytes)
            .ok_or(CodecError::Bounds)?;
        if reads > self.budget.max_page_reads || total > self.budget.max_page_bytes {
            return Err(CodecError::Bounds);
        }
        self.usage.page_reads = reads;
        self.usage.page_bytes = total;
        self.inner.read_exact(o, usage, witness)
    }
}
/// Two bounded passes over the same seekable incoming content. First validate
/// the exact full manifest and canonical stream, then authorize every exact
/// scope root and prove all current hot operations absent. Revalidate the
/// full stream in the proof pass, so changed content cannot authorize a
/// selector update. No provider I/O before first exact manifest validation.
pub const MAX_HOT_PROOF_ROWS: u64 = 65_536; // At most 2 MiB of exact per-row digests.
fn hot_row_digest(k: &[u8], v: &[u8]) -> Hash {
    let mut d = Sha256::new();
    d.update(b"PANGROVA-SNAPSHOT-HOT-ROW-V1\0");
    d.update((k.len() as u64).to_be_bytes());
    d.update(k);
    d.update((v.len() as u64).to_be_bytes());
    d.update(v);
    d.finalize().into()
}
pub fn verify_hot_archive_disjoint<R: Read + Seek, P: AuthorizedSnapshotArchiveReader>(
    source: &mut R,
    manifest_bytes: &[u8],
    cluster: &[u8],
    group: &[u8],
    snapshot_limits: SnapshotLimits,
    max_receipt: usize,
    max_anchors: usize,
    budget: SnapshotArchiveBudget,
    provider: &mut P,
) -> io::Result<VerifiedSnapshotArchive> {
    if budget.max_scopes == 0
        || budget.max_scopes > 4096
        || budget.max_hot_records == 0
        || budget.max_hot_records > snapshot_limits.max_records
        || budget.max_hot_records > MAX_HOT_PROOF_ROWS
        || budget.max_hot_bytes == 0
        || budget.max_hot_bytes > snapshot_limits.max_stream_bytes
        || budget.max_page_reads == 0
        || budget.max_page_bytes == 0
    {
        return Err(invalid("invalid global snapshot archive proof budget"));
    }
    let manifest = SnapshotManifest::decode(manifest_bytes, snapshot_limits).map_err(err)?;
    manifest.require_scope(cluster, group).map_err(err)?;
    let manifest_sha256 = sha(manifest_bytes);
    let last = manifest.last_applied;
    let validator = |f, k: &[u8], v: &[u8]| {
        record(f, k, v, last, max_receipt, max_anchors).map(|r| r.required_features)
    };
    let mut map = BTreeMap::new();
    let mut hot_row_hashes = Vec::new();
    let mut usage = ArchiveProofUsage::default();
    source.seek(SeekFrom::Start(0))?;
    read_snapshot(
        &mut *source,
        &manifest,
        cluster,
        group,
        snapshot_limits,
        validator,
        |f, k, v| {
            let rec = record(f, k, v, last, max_receipt, max_anchors).map_err(err)?;
            let scope = get(&mut map, &rec.scope_id, budget.max_scopes)?;
            match rec.value {
                RelativeValue::Route { binding, .. } => {
                    if binding.cluster_incarnation != cluster || binding.group_id != group {
                        return Err(invalid("snapshot archive route scope mismatch"));
                    }
                    assign(&mut scope.route, binding)?;
                }
                RelativeValue::ReceiptBudget(v) => assign(&mut scope.budget, v)?,
                RelativeValue::ArchiveRoot(v) => assign(&mut scope.root, v)?,
                RelativeValue::ArchiveRetention(value) => {
                    assign(&mut scope.policy, value)?;
                    assign(&mut scope.policy_hash, sha(v))?;
                }
                RelativeValue::ArchiveSafety(value) => {
                    value
                        .coverage
                        .require_applied(
                            last.ok_or_else(|| invalid("archive coverage lacks applied boundary"))?,
                        )
                        .map_err(err)?;
                    if let Some(c) = value.coverage.completed {
                        assign(&mut scope.coverage, c)?;
                    }
                    if let Some(p) = value.coverage.progress {
                        assign(&mut scope.progress, p)?;
                    }
                }
                RelativeValue::ArchiveTransfer(v) => assign(&mut scope.transfer, v)?,
                RelativeValue::Receipt(receipt) => {
                    let receipt_budget = scope
                        .budget
                        .as_ref()
                        .ok_or_else(|| invalid("hot receipt lacks original committed budget"))?;
                    let actual = state::decode_operation_receipt(
                        v,
                        receipt_budget.max_receipt_payload as usize,
                        receipt_budget.max_roster_anchors as usize,
                    )
                    .map_err(err)?;
                    if receipt != actual {
                        return Err(invalid("hot receipt differs under committed budget"));
                    }
                    let size = state::operation_receipt_storage_bytes(
                        &rec.scope_id,
                        &receipt,
                        receipt_budget.max_receipt_payload as usize,
                    )
                    .map_err(err)?;
                    let key =
                        state::receipt_key(1, &rec.scope_id, receipt.operation_id().map_err(err)?)
                            .map_err(err)?;
                    if key.get(9..) != Some(k)
                        || size
                            != u64::try_from(
                                k.len()
                                    .checked_add(v.len())
                                    .and_then(|n| n.checked_add(9))
                                    .ok_or_else(|| invalid("hot receipt byte overflow"))?,
                            )
                            .map_err(err)?
                    {
                        return Err(invalid("hot receipt exact stored identity differs"));
                    }
                    scope.count = scope
                        .count
                        .checked_add(1)
                        .ok_or_else(|| invalid("hot receipt count overflow"))?;
                    scope.bytes = scope
                        .bytes
                        .checked_add(size)
                        .ok_or_else(|| invalid("hot receipt bytes overflow"))?;
                    usage.hot_records = usage
                        .hot_records
                        .checked_add(1)
                        .ok_or_else(|| invalid("global hot receipt count overflow"))?;
                    usage.hot_bytes = usage
                        .hot_bytes
                        .checked_add(size)
                        .ok_or_else(|| invalid("global hot receipt byte overflow"))?;
                    if usage.hot_records > budget.max_hot_records
                        || usage.hot_bytes > budget.max_hot_bytes
                        || scope.count > receipt_budget.used_count
                        || scope.bytes > receipt_budget.used_bytes
                    {
                        return Err(invalid("snapshot archive proof hot roster capacity"));
                    }
                    hot_row_hashes.push(hot_row_digest(k, v));
                }
                _ => (),
            }
            Ok(())
        },
    )?;
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-SNAPSHOT-ARCHIVE-SCOPE-ROSTER-V1\0");
    digest.update(manifest_sha256);
    for (id, scope) in &map {
        let route = scope
            .route
            .as_ref()
            .ok_or_else(|| invalid("snapshot archive scope missing original route"))?;
        let current = scope
            .budget
            .as_ref()
            .ok_or_else(|| invalid("snapshot archive scope missing original budget"))?;
        let policy = scope
            .policy
            .as_ref()
            .ok_or_else(|| invalid("snapshot archive scope missing original policy"))?;
        let root = scope
            .root
            .as_ref()
            .ok_or_else(|| invalid("snapshot archive scope missing original root"))?;
        let transfer = scope
            .transfer
            .as_ref()
            .ok_or_else(|| invalid("snapshot archive scope missing original transfer"))?;
        let limits = policy.limits(current).map_err(err)?;
        if root.scope_id != *id
            || policy.scope_id != *id
            || transfer.scope_id != *id
            || transfer.cluster_incarnation != cluster
            || scope.count != current.used_count
            || scope.bytes != current.used_bytes
        {
            return Err(invalid(
                "snapshot archive scope or complete hot roster mismatch",
            ));
        }
        if let Some(index) = &root.index {
            transfer
                .namespace
                .require_index_ref(
                    cluster,
                    id,
                    transfer.prior_committed_sequence().map_err(err)?,
                    &index.object,
                    limits.max_object_bytes,
                )
                .map_err(err)?;
        }
        let commitment = root
            .require_original_transfer(transfer, limits)
            .map_err(err)?;
        if let Some(progress) = &scope.progress {
            if &progress.identity.route != route
                || Some(progress.identity.policy) != scope.policy_hash
            {
                return Err(invalid(
                    "snapshot current coverage cursor route/policy differs",
                ));
            }
            progress
                .require_selected(
                    root,
                    transfer,
                    last.ok_or_else(|| invalid("coverage cursor lacks applied boundary"))?,
                    limits,
                )
                .map_err(err)?;
        }
        provider
            .require_current_scope(
                route,
                root,
                manifest_sha256,
                last.ok_or_else(|| invalid("scope has no full applied boundary"))?,
            )
            .map_err(err)?;
        digest.update((id.len() as u64).to_be_bytes());
        digest.update(id);
        digest.update(commitment);
        digest.update(scope.count.to_be_bytes());
        digest.update(scope.bytes.to_be_bytes());
    }
    usage.scopes = u64::try_from(map.len()).map_err(err)?;
    source.seek(SeekFrom::Start(0))?;
    let mut checked = 0u64;
    read_snapshot(
        &mut *source,
        &manifest,
        cluster,
        group,
        snapshot_limits,
        validator,
        |f, k, v| {
            let rec = record(f, k, v, last, max_receipt, max_anchors).map_err(err)?;
            let RelativeValue::Receipt(receipt) = rec.value else {
                return Ok(());
            };
            let expected = hot_row_hashes
                .get(usize::try_from(checked).map_err(err)?)
                .ok_or_else(|| invalid("hot receipt roster changed before original I/O"))?;
            if *expected != hot_row_digest(k, v) {
                return Err(invalid(
                    "hot receipt exact bytes changed before original I/O",
                ));
            }
            let scope = map
                .get(&rec.scope_id)
                .ok_or_else(|| invalid("hot receipt scope changed during snapshot proof"))?;
            let root = scope
                .root
                .as_ref()
                .ok_or_else(|| invalid("hot receipt root missing"))?;
            let transfer = scope
                .transfer
                .as_ref()
                .ok_or_else(|| invalid("hot receipt transfer missing"))?;
            let limits = scope
                .policy
                .as_ref()
                .ok_or_else(|| invalid("hot receipt policy missing"))?
                .limits(
                    scope
                        .budget
                        .as_ref()
                        .ok_or_else(|| invalid("hot receipt budget missing"))?,
                )
                .map_err(err)?;
            let operation = receipt.operation_id().map_err(err)?;
            // The selected canonical empty tree has no provider objects.
            // Preserve both scope authorization cuts and the exact per-key
            // Merkle check without opening an external witness for each row.
            let proof = if root.count == 0 {
                root.empty_lookup_proof(limits).map_err(err)?
            } else {
                provider
                    .require_current_scope(
                        scope
                            .route
                            .as_ref()
                            .ok_or_else(|| invalid("hot receipt route absent"))?,
                        root,
                        manifest_sha256,
                        last.ok_or_else(|| invalid("scope has no applied boundary"))?,
                    )
                    .map_err(err)?;
                let mut reader = ChargedReader {
                    inner: provider,
                    budget,
                    usage: &mut usage,
                };
                let path = read_original_path(
                    root,
                    transfer,
                    &rec.scope_id,
                    operation,
                    &mut reader,
                    limits,
                    PathReadLimits {
                        max_page_reads: crate::index::DEPTH + 1,
                        max_total_bytes: (crate::index::DEPTH as u64 + 1) * MAX_PAGE_BYTES as u64,
                    },
                )
                .map_err(err)?;
                path.proof().map_err(err)?
            };
            if lookup(
                root,
                &rec.scope_id,
                operation,
                ReceiptKind::of(&receipt),
                receipt.intent_sha256().map_err(err)?,
                Some(&proof),
                limits,
            )
            .map_err(err)?
                != LookupDecision::ProvenNonmembership
            {
                return Err(invalid(
                    "snapshot hot operation already exists in immutable archive",
                ));
            }
            checked = checked
                .checked_add(1)
                .ok_or_else(|| invalid("checked hot roster overflow"))?;
            Ok(())
        },
    )?;
    if checked != usage.hot_records {
        return Err(invalid("snapshot hot roster changed during archive proof"));
    }
    // Revalidate the original role after all external reads, before handing a
    // process-local certificate to the same actual selector owner.
    for scope in map.values() {
        provider
            .require_current_scope(
                scope
                    .route
                    .as_ref()
                    .ok_or_else(|| invalid("archive route absent"))?,
                scope
                    .root
                    .as_ref()
                    .ok_or_else(|| invalid("archive root absent"))?,
                manifest_sha256,
                last.ok_or_else(|| invalid("scope has no applied boundary"))?,
            )
            .map_err(err)?;
    }
    let mut activation_scopes = Vec::with_capacity(map.len());
    let mut coverage_scopes = Vec::with_capacity(map.len());
    for s in map.into_values() {
        let limits = s
            .policy
            .as_ref()
            .ok_or_else(|| invalid("archive policy absent"))?
            .limits(
                s.budget
                    .as_ref()
                    .ok_or_else(|| invalid("archive budget absent"))?,
            )
            .map_err(err)?;
        let route = s.route.ok_or_else(|| invalid("archive route absent"))?;
        let root = s.root.ok_or_else(|| invalid("archive root absent"))?;
        let transfer = s
            .transfer
            .ok_or_else(|| invalid("archive transfer absent"))?;
        let policy = s
            .policy_hash
            .ok_or_else(|| invalid("archive policy digest absent"))?;
        activation_scopes.push((route, root));
        coverage_scopes.push((transfer, limits, s.coverage, policy));
    }
    Ok(VerifiedSnapshotArchive {
        manifest_sha256,
        manifest,
        scope_roster_sha256: digest.finalize().into(),
        usage,
        activation_scopes,
        coverage_scopes,
    })
}

#[cfg(test)]
mod tests {
    use super::super::{
        index::{prepare_page, verify_page_insert},
        retention::ArchiveGenesis,
        transfer::{ArchiveNamespace, SlotKind},
    };
    use super::*;
    use crate::{
        object::ObjectProvider,
        snapshot::SnapshotWriter,
        storage::{MembershipLimits, PersistedMembership, PersistedStoredMembership},
    };
    fn t(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 0,
        }
    }
    const SCOPE: &[u8] = crate::root::directory::EXECUTION_OWNER_SCOPE;
    const CLUSTER: &[u8] = b"cluster";
    const GROUP: &[u8] = b"group";
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: GROUP.to_vec(),
            scope_id: SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    fn snapshot_limits() -> SnapshotLimits {
        SnapshotLimits {
            membership: MembershipLimits {
                max_configs: 2,
                max_voters_per_config: 4,
                max_nodes: 4,
                max_endpoint_bytes: 128,
                max_payload_bytes: 4096,
            },
            supported_features: 1 | 8,
            max_manifest_bytes: 8192,
            max_records: 64,
            max_stream_bytes: 4 * 1024 * 1024,
            max_key_bytes: 2048,
            max_value_bytes: 131072,
        }
    }
    fn proof_budget() -> SnapshotArchiveBudget {
        SnapshotArchiveBudget {
            max_scopes: 2,
            max_hot_records: 8,
            max_hot_bytes: 65536,
            max_page_reads: 16,
            max_page_bytes: 2 * 1024 * 1024,
        }
    }
    fn receipt(op: &[u8]) -> OperationReceipt {
        crate::execution::owner::fixture_bulk_capacity(op.to_vec(), [3; 32], 1, t(20))
    }
    fn object(path: String, bytes: &[u8]) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            object_key: path,
            version_id: "original-exact-fixture".to_owned(),
            size_bytes: bytes.len() as i64,
            content_sha256: sha(bytes),
        }
    }
    #[derive(Default)]
    struct Reader {
        pages: BTreeMap<String, (ImmutableObjectRef, Vec<u8>)>,
        retained: BTreeMap<String, (ImmutableObjectRef, InstantValue)>,
        retention_calls: u64,
        reads: u64,
        checks: u64,
        deny_after: Option<u64>,
    }
    impl OriginalIndexReader for Reader {
        fn read_original(&mut self, o: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            self.reads += 1;
            let (expected, bytes) = self
                .pages
                .get(&o.object_key)
                .ok_or(CodecError::Inconsistent)?;
            if expected != o {
                return Err(CodecError::Inconsistent);
            }
            Ok(bytes.clone())
        }
    }
    impl super::super::index::coverage::OriginalCoverageReader for Reader {
        fn fixed_retention_witnessed(
            &mut self,
            o: &ImmutableObjectRef,
            required: InstantValue,
            _: &dyn WitnessProofSource,
        ) -> Result<super::super::safety::FixedRetentionEvidence, CodecError> {
            self.retention_calls += 1;
            let (actual, retained) = self
                .retained
                .get(&o.object_key)
                .ok_or(CodecError::Inconsistent)?;
            if actual != o {
                return Err(CodecError::Inconsistent);
            }
            super::super::safety::FixedRetentionEvidence::from_provider_observation(
                o,
                t(110),
                required,
                *retained,
                1024 * 1024,
            )
        }
        fn read_known_custody(
            &mut self,
            _: &super::super::roster::CapturedArchiveScope,
            _: u64,
            _: SlotKind,
            _: &ImmutableObjectRef,
        ) -> Result<Vec<u8>, CodecError> {
            Err(CodecError::Inconsistent)
        }
        fn fixed_retention_known_custody(
            &mut self,
            _: &super::super::roster::CapturedArchiveScope,
            _: u64,
            _: SlotKind,
            _: &ImmutableObjectRef,
            _: InstantValue,
        ) -> Result<super::super::safety::FixedRetentionEvidence, CodecError> {
            Err(CodecError::Inconsistent)
        }
    }
    impl WitnessedArchiveReader for Reader {
        fn new_witness(
            &mut self,
            r: Hash,
            b: PathReadLimits,
        ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
            Ok(super::super::index::FixtureWitnessBuilder::new(r, b))
        }
        fn read_exact(
            &mut self,
            o: &ImmutableObjectRef,
            usage: OriginalReadUse,
            _: &dyn WitnessProofSource,
        ) -> Result<Vec<u8>, CodecError> {
            if !matches!(usage,OriginalReadUse::Range{offset:0,length} if length==o.size_bytes as u64)
            {
                return Err(CodecError::Inconsistent);
            }
            if o.object_key.ends_with("/receipt") {
                let raw = receipt(b"archived").encode(32768)?;
                if sha(&raw) != o.content_sha256 {
                    return Err(CodecError::Checksum);
                }
                Ok(raw)
            } else {
                self.read_original(o)
            }
        }
    }
    impl AuthorizedSnapshotArchiveReader for Reader {
        fn require_current_scope(
            &mut self,
            r: &MetaScopeRoute,
            root: &ArchiveRoot,
            _manifest: Hash,
            applied: PersistedLogId,
        ) -> Result<(), CodecError> {
            self.checks += 1;
            if self.deny_after.is_some_and(|n| self.checks > n)
                || *r != route()
                || root.scope_id != SCOPE
                || applied
                    != (PersistedLogId {
                        term: 1,
                        node_id: 1,
                        index: 8,
                    })
            {
                return Err(CodecError::Inconsistent);
            }
            Ok(())
        }
    }
    fn fixture(
        hot: &[&[u8]],
        archived: bool,
        foreign_namespace: bool,
    ) -> (Vec<u8>, Vec<u8>, Reader) {
        let mut reader = Reader::default();
        let ns = ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            key_prefix: "fixture/archive".to_owned(),
        };
        let mut genesis = ArchiveGenesis::new(
            CLUSTER.to_vec(),
            SCOPE.to_vec(),
            ns.clone(),
            t(100),
            1000,
            60000,
            1024 * 1024,
            8192,
        )
        .unwrap();
        let mut budget = ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 8,
            max_bytes: 65536,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        };
        let lim = genesis.retention.limits(&budget).unwrap();
        if archived {
            let receipt = receipt(b"archived");
            let raw = receipt.encode(lim.max_receipt_payload).unwrap();
            let chunk = object(ns.key(CLUSTER, SCOPE, 1, SlotKind::Receipt).unwrap(), &raw);
            let leaf = ArchiveLeaf {
                scope_id: SCOPE.to_vec(),
                operation_id: b"archived".to_vec(),
                kind: ReceiptKind::ExecutionOwner,
                intent_sha256: [3; 32],
                absolute_deadline: t(20),
                applied_revision: 1,
                object: chunk,
                offset: 0,
                length: raw.len() as u64,
                receipt_sha256: sha(&raw),
            };
            let path = super::super::index::read_path(
                &genesis.root,
                &genesis.transfer,
                SCOPE,
                b"archived",
                &mut reader,
                lim,
                PathReadLimits {
                    max_page_reads: 1,
                    max_total_bytes: MAX_PAGE_BYTES as u64,
                },
            )
            .unwrap();
            let page = prepare_page(&genesis.root, &path, &leaf, lim).unwrap();
            let index = object(ns.key(CLUSTER, SCOPE, 1, SlotKind::Index).unwrap(), &page);
            genesis.root = verify_page_insert(
                &genesis.root,
                &path,
                &leaf,
                &raw,
                index.clone(),
                &page,
                fixture_coverage(&leaf.object, &index, lim),
                lim,
            )
            .unwrap()
            .next;
            reader.retained.insert(
                leaf.object.object_key.clone(),
                (leaf.object.clone(), t(250)),
            );
            reader
                .retained
                .insert(index.object_key.clone(), (index.clone(), t(300)));
            reader.pages.insert(index.object_key.clone(), (index, page));
            genesis.transfer.highwater = 1;
            if foreign_namespace {
                genesis.transfer.namespace.scope_sha256 = [8; 32];
            }
        }
        reader.reads = 0;
        let mut rows = Vec::new();
        for op in hot {
            let v = receipt(op);
            budget = budget
                .admit_encoded_bytes(
                    state::operation_receipt_storage_bytes(
                        SCOPE,
                        &v,
                        budget.max_receipt_payload as usize,
                    )
                    .unwrap(),
                )
                .unwrap()
                .unwrap();
            rows.push((
                SnapshotFamily::Auxiliary,
                state::receipt_key(1, SCOPE, op).unwrap(),
                v.encode(budget.max_receipt_payload as usize).unwrap(),
            ));
        }
        for (k, v) in [
            (
                state::route_key(1, SCOPE).unwrap(),
                state::encode_route(&route(), 1, 1).unwrap(),
            ),
            (
                state::receipt_budget_key(1, SCOPE).unwrap(),
                budget.encode(8).unwrap(),
            ),
            (
                state::clock_key(1, SCOPE).unwrap(),
                state::encode_clock(t(100), 1).unwrap(),
            ),
            (
                state::archive_root_key(1, SCOPE).unwrap(),
                genesis.root.encode(8, lim).unwrap(),
            ),
            (
                state::archive_retention_key(1, SCOPE).unwrap(),
                genesis.retention.encode(8).unwrap(),
            ),
            (
                state::archive_transfer_key(1, SCOPE).unwrap(),
                genesis.transfer.encode(8, lim.max_object_bytes).unwrap(),
            ),
            (
                state::archive_safety_key(1, SCOPE).unwrap(),
                genesis.barrier.encode(8, lim.max_object_bytes).unwrap(),
            ),
        ] {
            rows.push((SnapshotFamily::State, k, v));
        }
        rows.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        let limits = snapshot_limits();
        let mut writer = SnapshotWriter::new(Vec::new(), limits);
        for (f, k, v) in rows {
            writer
                .push(f, &k[9..], &v, &mut |f, k, v| {
                    state::validate_relative_record(f == SnapshotFamily::Auxiliary, k, v, 32768, 8)
                        .map(|r| r.required_features)
                })
                .unwrap();
        }
        let (content, metadata) = writer.finish().unwrap();
        let manifest = SnapshotManifest {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: GROUP.to_vec(),
            last_applied: Some(PersistedLogId {
                term: 1,
                node_id: 1,
                index: 8,
            }),
            membership: PersistedStoredMembership {
                log_id: None,
                membership: PersistedMembership {
                    configs: vec![],
                    nodes: vec![],
                },
            },
            content: metadata,
        };
        (manifest.encode(limits).unwrap(), content, reader)
    }
    fn verify(
        manifest: &[u8],
        content: &[u8],
        reader: &mut Reader,
        budget: SnapshotArchiveBudget,
    ) -> io::Result<VerifiedSnapshotArchive> {
        verify_hot_archive_disjoint(
            &mut io::Cursor::new(content),
            manifest,
            CLUSTER,
            GROUP,
            snapshot_limits(),
            32768,
            8,
            budget,
            reader,
        )
    }
    #[test]
    fn empty_archive_proves_every_operation_between_scope_checks_without_provider_reads() {
        let (m, c, mut p) = fixture(&[b"live-a", b"live-b", b"live-c"], false, false);
        let proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert_eq!(proof.usage().hot_records, 3);
        assert_eq!(proof.usage().page_reads, 0);
        assert_eq!(p.reads, 0);
        assert_eq!(p.checks, 2);
        p.deny_after = Some(2);
        assert!(proof
            .consume_for_selector(&m, snapshot_limits(), &mut p)
            .is_err());
        assert_eq!(p.checks, 3);
        for allowed in [0, 1] {
            let (m, c, mut p) = fixture(&[b"live-a", b"live-b"], false, false);
            p.deny_after = Some(allowed);
            assert!(verify(&m, &c, &mut p, proof_budget()).is_err());
            assert_eq!(p.checks, allowed + 1);
            assert_eq!(p.reads, 0);
        }
    }

    #[test]
    fn exact_hot_roster_disjoint_and_manifest_binding() {
        let (m, c, mut p) = fixture(&[b"live-a", b"live-b"], true, false);
        let proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert_eq!(proof.usage().hot_records, 2);
        assert_eq!(proof.usage().scopes, 1);
        assert_eq!(proof.usage().page_reads, 2);
        assert_eq!(p.reads, 2);
        assert_eq!(p.checks, 4);
        proof.require_manifest(&m, snapshot_limits()).unwrap();
        let mut changed = SnapshotManifest::decode(&m, snapshot_limits()).unwrap();
        changed.last_applied.as_mut().unwrap().node_id = 2;
        assert!(proof
            .require_manifest(
                &changed.encode(snapshot_limits()).unwrap(),
                snapshot_limits()
            )
            .is_err());
        assert_eq!(
            proof
                .consume_for_selector(&m, snapshot_limits(), &mut p)
                .unwrap()
                .hot_records,
            2
        );
        assert_eq!(p.checks, 5);
        let (m, c, mut p) = fixture(&[b"live"], false, false);
        let proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert_eq!(proof.usage().page_reads, 0);
        assert_eq!(p.reads, 0);
    }
    #[test]
    fn reachable_cold_receipt_and_page_retention_is_exact_cumulative_and_post_io() {
        use super::super::index::coverage::CoverageBudget;
        let budget = CoverageBudget {
            max_pages: 2,
            max_page_bytes: 2 * MAX_PAGE_BYTES as u64,
            max_retention_calls: 2,
            max_logical_receipt_bytes: 65536,
        };
        let (m, c, mut p) = fixture(&[b"live"], true, false);
        let mut proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert_eq!(proof.usage().page_reads, 1);
        assert_eq!(
            proof
                .verify_reachable_retention(&mut p, t(200), t(100), budget, &mut || Ok(t(111)))
                .unwrap(),
            Some(t(250))
        );
        assert_eq!(proof.usage().page_reads, 2);
        assert_eq!(p.retention_calls, 2);
        let (m, c, mut p) = fixture(&[b"live"], true, false);
        let mut proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert!(proof
            .verify_reachable_retention(
                &mut p,
                t(200),
                t(100),
                CoverageBudget {
                    max_pages: 1,
                    ..budget
                },
                &mut || Ok(t(111))
            )
            .is_err());
        assert_eq!(p.retention_calls, 0);
        let (m, c, mut p) = fixture(&[], true, false);
        p.retained.retain(|k, _| k.ends_with("/index"));
        let mut proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert!(proof
            .verify_reachable_retention(&mut p, t(200), t(100), budget, &mut || Ok(t(111)))
            .is_err());
        let (m, c, mut p) = fixture(&[], true, false);
        let mut proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert!(proof
            .verify_reachable_retention(&mut p, t(200), t(100), budget, &mut || Ok(t(109)))
            .is_err());
        let (m, c, mut p) = fixture(&[], false, false);
        let mut proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert_eq!(
            proof
                .verify_reachable_retention(&mut p, t(200), t(100), budget, &mut || Ok(t(111)))
                .unwrap(),
            None
        );
        assert_eq!(p.retention_calls, 0);
    }
    #[test]
    fn duplicate_known_archived_op_never_activates() {
        let (m, c, mut p) = fixture(&[b"archived"], true, false);
        let error = verify(&m, &c, &mut p, proof_budget()).unwrap_err();
        assert!(error.to_string().contains("already exists"));
        assert_eq!(p.reads, 1);
    }
    #[test]
    fn global_budget_missing_provider_bad_namespace_and_changed_stream_fail_before_publication() {
        let (m, c, mut p) = fixture(&[b"live-a", b"live-b"], true, false);
        let error = verify(
            &m,
            &c,
            &mut p,
            SnapshotArchiveBudget {
                max_page_reads: 1,
                ..proof_budget()
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("Bounds"));
        assert_eq!(p.reads, 1);
        let (m, c, mut p) = fixture(&[b"live"], true, false);
        p.pages.clear();
        assert!(verify(&m, &c, &mut p, proof_budget()).is_err());
        assert_eq!(p.reads, 1);
        let (m, c, mut p) = fixture(&[b"live"], true, true);
        assert!(verify(&m, &c, &mut p, proof_budget()).is_err());
        assert_eq!(p.reads, 0);
        assert_eq!(p.checks, 0);
        let (m, mut c, mut p) = fixture(&[b"live"], true, false);
        c[0] ^= 1;
        assert!(verify(&m, &c, &mut p, proof_budget()).is_err());
        assert_eq!(p.reads, 0);
        assert_eq!(p.checks, 0);
        let (m, c, mut p) = fixture(&[b"live"], true, false);
        p.deny_after = Some(1);
        assert!(verify(&m, &c, &mut p, proof_budget()).is_err());
        assert_eq!(p.reads, 0);
        assert_eq!(p.checks, 2);
    }
    #[test]
    fn second_pass_replaced_hot_identity_never_opens_provider_and_selector_rechecks_role() {
        struct Mutable {
            first: Vec<u8>,
            next: Vec<u8>,
            pass: u8,
            cursor: io::Cursor<Vec<u8>>,
        }
        impl Read for Mutable {
            fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
                self.cursor.read(b)
            }
        }
        impl Seek for Mutable {
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.pass += 1;
                self.cursor = io::Cursor::new(if self.pass == 1 {
                    self.first.clone()
                } else {
                    self.next.clone()
                });
                self.cursor.seek(pos)
            }
        }
        let (m, c, mut p) = fixture(&[b"live-a"], true, false);
        let (_, different, _) = fixture(&[b"live-b"], true, false);
        let mut input = Mutable {
            first: c,
            next: different,
            pass: 0,
            cursor: io::Cursor::new(Vec::new()),
        };
        let error = verify_hot_archive_disjoint(
            &mut input,
            &m,
            CLUSTER,
            GROUP,
            snapshot_limits(),
            32768,
            8,
            proof_budget(),
            &mut p,
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("exact bytes changed before original I/O"));
        assert_eq!(p.reads, 0);
        let (m, c, mut p) = fixture(&[b"live-a"], true, false);
        p.deny_after = Some(3);
        let proof = verify(&m, &c, &mut p, proof_budget()).unwrap();
        assert!(proof
            .consume_for_selector(&m, snapshot_limits(), &mut p)
            .is_err());
        assert_eq!(p.checks, 4);
    }
}

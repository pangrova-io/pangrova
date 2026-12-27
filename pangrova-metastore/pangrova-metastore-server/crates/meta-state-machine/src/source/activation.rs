//! Same-view initial source roster activation proof. No provider I/O or
//! mutable authority is manufactured by scope activation. The caller must
//! separately qualify the original immutable external manifest against the
//! committed pending recovery and persist its exact provenance receipt.
use crate::source::{
    snapshot::{SourceSnapshotContext, SourceSnapshotProof, VerifiedCatalog},
    SourceImportView,
};
use meta_protocol::{
    command::InstantValue,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    root::scope::ScopeRecoveryPending,
    source::acl::AclCell,
    source::bootstrap::import::{
        source_bootstrap_import_progress_key, SourceBootstrapImportProgress,
    },
    source::bootstrap::receipt::{
        source_bootstrap_receipt_key, SourceBootstrapEvidence, SourceBootstrapReceipt,
        VerifiedSourceBootstrap,
    },
    source::policy::{
        source_scope_policy_key, InitialSourceRoster, SourceActivationBounds, SourceScopePolicy,
    },
    source::publication::{validate_source_relative_record, SourceRelativeValue},
    state::generation_prefix,
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::io;

const SOURCE_TAGS: [u8; 9] = [30, 31, 32, 33, 35, 36, 37, 38, 41];
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Finite admission bound selected by the original group capacity owner.
/// A roster above this tranche's atomic comparison bound remains inactive.
pub struct SourceActivationPlan {
    initial_rows_sha256: meta_protocol::index::Hash,
    selected: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    receipt_raw: Option<Vec<u8>>,
}
impl SourceActivationPlan {
    /// Append exact preimages only to the caller's original single ApplyCore
    /// batch, after all other recovery and provenance checks succeed.
    pub fn compare_selected(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (key, raw) in self.selected {
            batch
                .compare(Family::State, &key, raw.as_deref())
                .map_err(err)?;
        }
        Ok(())
    }
}

/// Verify the exact positive committed source roster from the same pinned
/// group generation as root recovery. No promotion before the selected
/// original immutable bootstrap provenance has actually been verified.
pub fn prepare_source_scope_activation(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    clock: InstantValue,
    policy: &SourceScopePolicy,
    pending: &ScopeRecoveryPending,
    verified: &VerifiedSourceBootstrap,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<SourceActivationPlan> {
    let plan =
        prepare_initial_roster(view, generation, previous, clock, policy, pending, provider)?;
    let raw = plan
        .receipt_raw
        .as_deref()
        .ok_or_else(|| err("source bootstrap provenance absent"))?;
    verified
        .require_selected(raw, plan.initial_rows_sha256, pending, policy, previous)
        .map_err(err)?;
    Ok(plan)
}

/// Same pending root command32 receives independent original provider
/// evidence only after actual immutable-manifest readback. No public
/// authority, no arbitrary source row insertion, and no second ledger.
/// Root owner must already prove exact current Provisioning route,
/// process enrollment and configured admin, and compare those same rows.
pub struct SourceBootstrapAdmission {
    plan: SourceActivationPlan,
    receipt_key: Vec<u8>,
    new_receipt: Option<Vec<u8>>,
    pub receipt: SourceBootstrapReceipt,
}
impl SourceBootstrapAdmission {
    pub fn is_new(&self) -> bool {
        self.new_receipt.is_some()
    }
    pub fn append_to(self, batch: &mut AtomicBatch) -> io::Result<()> {
        self.plan.compare_selected(batch)?;
        if let Some(raw) = self.new_receipt {
            batch
                .put(Family::State, &self.receipt_key, &raw)
                .map_err(err)?;
        }
        Ok(())
    }
}
pub fn prepare_source_bootstrap_receipt(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    clock: InstantValue,
    policy: &SourceScopePolicy,
    pending: &ScopeRecoveryPending,
    evidence: &SourceBootstrapEvidence,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<SourceBootstrapAdmission> {
    if !previous.at_or_before(applied) || previous.index >= applied.index {
        return Err(err("invalid source bootstrap apply cut"));
    }
    evidence
        .verify(pending, policy, previous, provider)
        .map_err(err)?;
    let plan =
        prepare_initial_roster(view, generation, previous, clock, policy, pending, provider)?;
    let (receipt, new_receipt) = if let Some(raw) = plan.receipt_raw.as_deref() {
        let current = SourceBootstrapReceipt::decode(raw).map_err(err)?;
        if current.initial_rows_sha256 != plan.initial_rows_sha256
            || &current.evidence != evidence
            || !current.admitted.at_or_before(previous)
        {
            return Err(err(
                "different original source bootstrap proof already admitted",
            ));
        }
        (current, None)
    } else {
        let current = SourceBootstrapReceipt {
            initial_rows_sha256: plan.initial_rows_sha256,
            evidence: evidence.clone(),
            admitted: applied,
        };
        let raw = current.encode().map_err(err)?;
        (current, Some(raw))
    };
    let receipt_key = source_bootstrap_receipt_key(generation).map_err(err)?;
    Ok(SourceBootstrapAdmission {
        plan,
        receipt_key,
        new_receipt,
        receipt,
    })
}
fn prepare_initial_roster(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    clock: InstantValue,
    policy: &SourceScopePolicy,
    pending: &ScopeRecoveryPending,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<SourceActivationPlan> {
    let limits: SourceActivationBounds = policy.activation_bounds().map_err(err)?;
    if pending.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
        || previous.index == 0
        || limits.primary_records < 4
        || limits.primary_bytes == 0
    {
        return Err(err("invalid source activation scope/bounds"));
    }
    let policy_key = source_scope_policy_key(generation).map_err(err)?;
    let policy_raw = view
        .read(Family::State, &policy_key)
        .map_err(err)?
        .ok_or_else(|| err("source scope policy absent"))?;
    let (revision, current) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
    if revision > previous.index || &current != policy {
        return Err(err("source activation policy mismatch"));
    }
    let mut bytes_remaining = limits
        .primary_bytes
        .checked_sub(policy_key.len())
        .and_then(|n| n.checked_sub(policy_raw.len()))
        .ok_or_else(|| err("source activation policy exceeds compare budget"))?;
    let receipt_key = source_bootstrap_receipt_key(generation).map_err(err)?;
    let receipt_raw = view.read(Family::State, &receipt_key).map_err(err)?;
    for key in [&policy_key, &receipt_key] {
        if view.read(Family::Auxiliary, key).map_err(err)?.is_some() {
            return Err(err("source policy/provenance in wrong column family"));
        }
    }
    bytes_remaining = bytes_remaining
        .checked_sub(receipt_key.len())
        .and_then(|n| n.checked_sub(receipt_raw.as_ref().map_or(0, Vec::len)))
        .ok_or_else(|| err("source bootstrap provenance exceeds compare budget"))?;
    let progress_key = source_bootstrap_import_progress_key(generation).map_err(err)?;
    let progress_raw = view
        .read(Family::State, &progress_key)
        .map_err(err)?
        .ok_or_else(|| err("source bootstrap import progress absent"))?;
    if view
        .read(Family::Auxiliary, &progress_key)
        .map_err(err)?
        .is_some()
    {
        return Err(err("source import progress in wrong column family"));
    }
    let (progress_revision, progress) =
        SourceBootstrapImportProgress::decode(&progress_raw).map_err(err)?;
    if progress_revision > previous.index || !progress.complete(pending, policy).map_err(err)? {
        return Err(err("original source bootstrap import is incomplete"));
    }
    bytes_remaining = bytes_remaining
        .checked_sub(progress_key.len())
        .and_then(|n| n.checked_sub(progress_raw.len()))
        .ok_or_else(|| err("source import progress exceeds compare budget"))?;
    let config_key =
        meta_protocol::source::qualification::catalog_config_qualification_key(generation)
            .map_err(err)?;
    let config_raw = view
        .read(Family::State, &config_key)
        .map_err(err)?
        .ok_or_else(|| err("independent catalog config qualification absent"))?;
    if view
        .read(Family::Auxiliary, &config_key)
        .map_err(err)?
        .is_some()
    {
        return Err(err("catalog config qualification in wrong family"));
    }
    let (config_revision, config) =
        meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
            &config_raw,
        )
        .map_err(err)?;
    if config_revision > previous.index || config_revision < revision {
        return Err(err("catalog qualification outside selected policy"));
    }
    let catalog = VerifiedCatalog::verify(policy, &config, provider)?;
    bytes_remaining = bytes_remaining
        .checked_sub(config_key.len())
        .and_then(|n| n.checked_sub(config_raw.len()))
        .ok_or_else(|| err("catalog config qualification exceeds compare budget"))?;
    let mut selected = vec![
        (policy_key, Some(policy_raw)),
        (receipt_key, receipt_raw.clone()),
        (progress_key, Some(progress_raw)),
        (config_key, Some(config_raw)),
    ];
    let rows = read_initial_rows(
        view,
        generation,
        &limits,
        limits.primary_records - selected.len(),
        bytes_remaining,
    )?;
    let import = SourceImportView {
        view,
        generation,
        previous,
        clock,
        policy,
        pending,
        provider,
    };
    let initial_rows_sha256 = validate_initial_rows(
        import,
        catalog,
        previous,
        &progress,
        &limits,
        rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice())),
        &[],
    )?;
    selected.extend(rows.into_iter().map(|(key, raw)| (key, Some(raw))));
    Ok(SourceActivationPlan {
        initial_rows_sha256,
        selected,
        receipt_raw,
    })
}

type InitialRow = (Vec<u8>, Vec<u8>);

/// Only the final page needs the bounded prefix scan. A broken selected
/// prefix is a store error. An invalid proposal cannot consume its identity.
pub(super) fn check_final_page(
    import: SourceImportView<'_, '_>,
    catalog: VerifiedCatalog,
    applied: PersistedLogId,
    current: Option<&SourceBootstrapImportProgress>,
    progress: &SourceBootstrapImportProgress,
    projected: &[InitialRow],
    budget: (&[u8], &[u8]),
) -> io::Result<bool> {
    let SourceImportView {
        view,
        generation,
        previous,
        policy,
        pending,
        ..
    } = import;
    let limits = policy.activation_bounds().map_err(err)?;
    let mut prefix = read_initial_rows(
        view,
        generation,
        &limits,
        limits.primary_records,
        limits.primary_bytes,
    )?;
    let mut proof = meta_protocol::source::bootstrap::import::PendingSourceImportProof::new();
    for (key, raw) in &prefix {
        let relative = key.get(9..).ok_or_else(|| err("source prefix key"))?;
        if validate_source_relative_record(false, relative, raw)
            .map_err(err)?
            .revision
            > previous.index
        {
            return Err(err("source prefix exceeds applied boundary"));
        }
        proof.observe(relative, raw).map_err(err)?;
    }
    proof.finish(pending, policy, current, None).map_err(err)?;
    prefix.retain(|(key, _)| key.as_slice() != budget.0);
    let rows = prefix
        .iter()
        .chain(projected)
        .map(|(key, raw)| (key.as_slice(), raw.as_slice()))
        .chain(std::iter::once(budget));
    match validate_initial_rows(import, catalog, applied, progress, &limits, rows, projected) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::InvalidData => Ok(false),
        Err(e) => Err(e),
    }
}

fn read_initial_rows(
    view: &ReadView<'_>,
    generation: u64,
    limits: &SourceActivationBounds,
    max_records: usize,
    mut bytes_remaining: usize,
) -> io::Result<Vec<InitialRow>> {
    let mut rows = Vec::new();
    for tag in SOURCE_TAGS {
        let mut begin = generation_prefix(generation).map_err(err)?;
        begin.push(tag);
        let mut end = begin.clone();
        *end.last_mut().ok_or_else(|| err("source tag prefix"))? = tag + 1;
        // These primary kinds never belong to the Auxiliary family. Do not
        // silently accept an imported duplicate record under the wrong family.
        let mut aux = view
            .state_cursor(
                StateFamily::Auxiliary,
                ScanStart::Inclusive(&begin),
                Some(&end),
            )
            .map_err(err)?;
        let unexpected = aux
            .next_page(1, limits.max_key_bytes + limits.max_value_bytes)
            .map_err(err)?;
        if unexpected.has_more || !unexpected.records.is_empty() {
            return Err(err("source authority in wrong column family"));
        }
        let mut cursor = view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&begin), Some(&end))
            .map_err(err)?;
        loop {
            // One record at a time keeps traversal bounded independently of
            // the physical page cap. The plan itself is bounded and checked.
            let page = cursor
                .next_page(1, limits.max_key_bytes + limits.max_value_bytes)
                .map_err(err)?;
            if page.has_more && page.records.is_empty() {
                return Err(err("source activation scan cannot progress"));
            }
            for row in page.records {
                if rows.len() >= max_records {
                    return Err(err("source activation comparison count exceeded"));
                }
                let size = row
                    .key
                    .len()
                    .checked_add(row.value.len())
                    .ok_or_else(|| err("source activation row size overflow"))?;
                bytes_remaining = bytes_remaining
                    .checked_sub(size)
                    .ok_or_else(|| err("source activation comparison bytes exceeded"))?;
                rows.push((row.key, row.value));
            }
            if !page.has_more {
                break;
            }
        }
    }
    Ok(rows)
}

fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

/// The same domain closure proves both the projected import and the selected
/// roster during receipt issuance, restart and activation.
fn validate_initial_rows<'a>(
    import: SourceImportView<'_, '_>,
    catalog: VerifiedCatalog,
    applied: PersistedLogId,
    progress: &SourceBootstrapImportProgress,
    limits: &SourceActivationBounds,
    rows: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    projected: &[InitialRow],
) -> io::Result<meta_protocol::index::Hash> {
    let SourceImportView {
        view,
        generation,
        clock,
        policy,
        provider,
        ..
    } = import;
    let mut context = SourceSnapshotContext::new(
        view,
        generation,
        applied,
        clock,
        provider,
        limits.reference_records,
        limits.reference_bytes,
    )?
    .with_initial_roster(catalog, projected);
    let mut proof = SourceSnapshotProof::new(limits.primary_records, limits.primary_bytes)?;
    let mut roster = InitialSourceRoster::new();
    let mut authorization_revision = None;
    let mut last_relative = None;
    for (key, raw) in rows {
        let size = key
            .len()
            .checked_add(raw.len())
            .ok_or_else(|| invalid("source row length overflow"))?;
        let record = validate_source_relative_record(
            false,
            key.get(9..)
                .ok_or_else(|| invalid("source activation key"))?,
            raw,
        )
        .map_err(invalid)?;
        if let SourceRelativeValue::Catalog(c) = &record.value {
            use meta_protocol::source::catalog::CatalogCell;
            let d =
                match c {
                    CatalogCell::Current(v) | CatalogCell::Revision(v) => v,
                    CatalogCell::ConfigTransfer(_) => return Err(invalid(
                        "initial source bootstrap cannot contain live catalog provider transfer",
                    )),
                };
            policy
                .catalog_config_provider
                .require_descriptor(d)
                .map_err(invalid)?;
        }
        context.check(&record)?;
        proof.observe(&record, size)?;
        if let SourceRelativeValue::Acl(AclCell::AuthorizationRevision(revision)) = &record.value {
            if authorization_revision.replace(*revision).is_some() {
                return Err(invalid("duplicate source authorization revision"));
            }
        }
        if let SourceRelativeValue::Budget(b) = &record.value {
            if b.max_catalog_records != policy.catalog_baseline_max_records
                || b.max_catalog_bytes != policy.catalog_baseline_max_bytes
            {
                return Err(invalid("source activation exact catalog capacity mismatch"));
            }
        } else {
            if key.len()
                > usize::try_from(policy.initial_authority.max_key_bytes).map_err(invalid)?
                || raw.len()
                    > usize::try_from(policy.initial_authority.max_value_bytes).map_err(invalid)?
            {
                return Err(invalid("source initial row exceeds signed physical bounds"));
            }
            let relative = key
                .get(9..)
                .ok_or_else(|| invalid("source activation relative key"))?;
            roster.observe(relative, raw).map_err(invalid)?;
            last_relative = Some(relative.to_vec());
        }
    }
    let capacity = proof.finish()?;
    if capacity != Some((policy.maximum_records, policy.maximum_bytes)) {
        return Err(invalid("source activation exact domain budget mismatch"));
    }
    let initial_rows_sha256 = roster.initial_rows_sha256();
    let (hash, records, bytes) = roster.finish();
    let expected = &policy.initial_authority;
    if hash != expected.semantic_roster_sha256
        || records != expected.records
        || bytes != expected.bytes
        || authorization_revision != Some(expected.authorization_revision)
        || last_relative.as_deref() != Some(progress.last_relative_key.as_slice())
    {
        return Err(invalid(
            "source activation exact initial authority mismatch",
        ));
    }
    Ok(initial_rows_sha256)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn initial_roster_hash_binds_exact_relative_key_raw_bytes_and_count() {
        let v = AclCell::AuthorizationRevision(8);
        let first = v.encode(4).unwrap();
        let second = v.encode(6).unwrap();
        let key1 = v.identity().key(7).unwrap();
        let key2 = v.identity().key(19).unwrap();
        let mut a = InitialSourceRoster::new();
        a.observe(&key1[9..], &first).unwrap();
        let mut b = InitialSourceRoster::new();
        b.observe(&key2[9..], &second).unwrap();
        assert_eq!(a.finish(), b.finish());
        let mut a = InitialSourceRoster::new();
        a.observe(&key1[9..], &first).unwrap();
        let changed = AclCell::AuthorizationRevision(9).encode(4).unwrap();
        let mut b = InitialSourceRoster::new();
        b.observe(&key2[9..], &changed).unwrap();
        assert_ne!(a.finish(), b.finish());
    }
}

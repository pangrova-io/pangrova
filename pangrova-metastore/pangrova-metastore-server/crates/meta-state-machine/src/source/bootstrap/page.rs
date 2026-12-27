//! Original source initialization while the selected root scope is
//! Provisioning. Same current root actor, pending route and shared operation
//! receipt are owned by the caller's sole ApplyCore. This module accepts
//! only independently signed exact original typed rows; no generic KV.
use super::{err, read_only_primary, selected_policy};
use meta_protocol::{
    command::InstantValue,
    root::{actor::RootActorRejection, scope::ScopeRecoveryPending},
    source::bootstrap::import::{
        source_bootstrap_import_progress_key, SourceBootstrapImportPage,
        SourceBootstrapImportProgress, MAX_SOURCE_BOOTSTRAP_PAGE_BYTES,
        MAX_SOURCE_BOOTSTRAP_PAGE_ROWS,
    },
    source::bootstrap::receipt::source_bootstrap_receipt_key,
    source::budget::{source_domain_budget_key, SourceDomainBudget},
    source::policy::SourceScopePolicy,
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
pub struct SourceBootstrapPageAdmission {
    selected: Vec<(Family, Vec<u8>, Option<Vec<u8>>)>,
    writes: Vec<(Vec<u8>, Vec<u8>)>,
    pub progress: SourceBootstrapImportProgress,
}
impl SourceBootstrapPageAdmission {
    pub fn is_new(&self) -> bool {
        !self.writes.is_empty()
    }
    pub fn append_to(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (family, key, raw) in self.selected {
            batch.compare(family, &key, raw.as_deref()).map_err(err)?;
        }
        for (key, raw) in self.writes {
            batch.put(Family::State, &key, &raw).map_err(err)?;
        }
        Ok(())
    }
}

struct ProjectedPage {
    rows: Vec<(Vec<u8>, Vec<u8>)>,
    deltas: Vec<(Option<u64>, Option<u64>, bool)>,
    last_relative_key: Vec<u8>,
}

/// The authenticated pending route and the previous committed position all
/// belong to one pinned view. Raft may only preview the proposed page.
#[derive(Clone, Copy)]
pub struct SourceImportView<'a, 'db> {
    pub view: &'a ReadView<'db>,
    pub generation: u64,
    pub previous: PersistedLogId,
    pub clock: InstantValue,
    pub policy: &'a SourceScopePolicy,
    pub pending: &'a ScopeRecoveryPending,
    pub provider: &'a rustls::crypto::CryptoProvider,
}

fn project_page(
    page: &SourceBootstrapImportPage,
    policy: &SourceScopePolicy,
    current: Option<&SourceBootstrapImportProgress>,
    generation: u64,
    revision: u64,
) -> Result<ProjectedPage, RootActorRejection> {
    use meta_protocol::source::{bootstrap::import::SourceBootstrapCell, catalog::CatalogCell};
    use RootActorRejection::{Capacity, Conflict, PermissionDenied};
    let authority = &policy.initial_authority;
    if page.ordinal != current.map_or(0, |p| p.next_ordinal)
        || page.ordinal >= authority.pages
        || page.rows.is_empty()
        || page.rows.len() > MAX_SOURCE_BOOTSTRAP_PAGE_ROWS
    {
        return Err(Conflict);
    }
    let mut last = current.map_or_else(Vec::new, |p| p.last_relative_key.clone());
    let mut rows = Vec::with_capacity(page.rows.len() + 2);
    let mut deltas = Vec::with_capacity(page.rows.len());
    let mut bytes = 0u64;
    let mut authorization_revision = None;
    for cell in &page.rows {
        // Subject keys precede their required query admissions in this
        // snapshot layout. Importing both at page revisions can never
        // prove that admission strictly preceded subject issuance.
        if matches!(cell, SourceBootstrapCell::Subject(_)) {
            return Err(Conflict);
        }
        if let SourceBootstrapCell::Acl(
            meta_protocol::source::acl::AclCell::AuthorizationRevision(rev),
        ) = cell
        {
            authorization_revision = Some(*rev);
        }
        if let SourceBootstrapCell::Catalog(catalog) = cell {
            let descriptor = match catalog {
                CatalogCell::Current(d) | CatalogCell::Revision(d) => d,
                CatalogCell::ConfigTransfer(_) => return Err(PermissionDenied),
            };
            policy
                .catalog_config_provider
                .require_descriptor(descriptor)
                .map_err(|_| PermissionDenied)?;
        }
        let (key, raw) = cell
            .encode_selected(generation, revision)
            .map_err(|_| Conflict)?;
        let relative = key.get(9..).ok_or(Conflict)?;
        if last.as_slice() >= relative
            || key.len() > authority.max_key_bytes as usize
            || raw.len() > authority.max_value_bytes as usize
        {
            return Err(Conflict);
        }
        let size = key.len().checked_add(raw.len()).ok_or(Capacity)? as u64;
        bytes = bytes.checked_add(size).ok_or(Capacity)?;
        if bytes > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES as u64 {
            return Err(Capacity);
        }
        last = relative.to_vec();
        deltas.push((None, Some(size), cell.is_current_catalog()));
        rows.push((key, raw));
    }
    authority
        .require_authorization_span(
            current.map(|p| p.last_relative_key.as_slice()),
            &last,
            authorization_revision,
        )
        .map_err(|_| Conflict)?;
    let pages_left = authority.pages - page.ordinal - 1;
    let rows_left = authority
        .records
        .checked_sub(current.map_or(0, |p| p.records))
        .and_then(|n| n.checked_sub(rows.len() as u64))
        .ok_or(Conflict)?;
    let bytes_left = authority
        .bytes
        .checked_sub(current.map_or(0, |p| p.bytes))
        .and_then(|n| n.checked_sub(bytes))
        .ok_or(Conflict)?;
    // Every remaining page is non-empty and the final page must exhaust both
    // signed totals. A valid signature alone does not prove either invariant.
    authority
        .require_remaining(pages_left, rows_left, bytes_left)
        .map_err(|_| Conflict)?;
    Ok(ProjectedPage {
        rows,
        deltas,
        last_relative_key: last,
    })
}

impl SourceImportView<'_, '_> {
    /// Fixed-width revisions allow a proposal to be checked at the pinned
    /// position without constructing a synthetic log ID or exposing writes.
    pub fn check_page(
        self,
        page: &SourceBootstrapImportPage,
    ) -> io::Result<Result<(), RootActorRejection>> {
        Ok(self.plan(self.previous, page)?.and_then(|admission| {
            if admission.is_new() {
                Ok(())
            } else {
                Err(RootActorRejection::Conflict)
            }
        }))
    }

    /// Only the root command owner may append these writes after the exact
    /// operation receipt, pending route and actor checks.
    pub(crate) fn prepare_page(
        self,
        applied: PersistedLogId,
        page: &SourceBootstrapImportPage,
    ) -> io::Result<Result<SourceBootstrapPageAdmission, RootActorRejection>> {
        if self.generation == 0
            || !self.previous.at_or_before(applied)
            || self.previous.index >= applied.index
        {
            return Err(err("invalid source bootstrap apply position"));
        }
        self.plan(applied, page)
    }

    fn plan(
        self,
        applied: PersistedLogId,
        page: &SourceBootstrapImportPage,
    ) -> io::Result<Result<SourceBootstrapPageAdmission, RootActorRejection>> {
        let Self {
            view,
            generation,
            previous,
            policy,
            pending,
            provider,
            ..
        } = self;
        if page.verify(pending, policy, previous, provider).is_err() {
            return Ok(Err(RootActorRejection::PermissionDenied));
        }
        let mut selected = Vec::new();
        let (policy_key, policy_raw, policy_rev) =
            selected_policy(view, generation, previous, policy)?;
        selected.push((Family::Auxiliary, policy_key.clone(), None));
        selected.push((Family::State, policy_key, Some(policy_raw)));
        let config_key =
            meta_protocol::source::qualification::catalog_config_qualification_key(generation)
                .map_err(err)?;
        let config_raw = read_only_primary(view, &config_key)?
            .ok_or_else(|| err("independent catalog config qualification absent"))?;
        let (config_rev, config) =
            meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
                &config_raw,
            )
            .map_err(err)?;
        if config_rev > previous.index || config_rev < policy_rev {
            return Err(err("catalog config qualification outside selected policy"));
        }
        let catalog = crate::source::snapshot::VerifiedCatalog::verify(policy, &config, provider)?;
        selected.push((Family::Auxiliary, config_key.clone(), None));
        selected.push((Family::State, config_key, Some(config_raw)));
        let receipt_key = source_bootstrap_receipt_key(generation).map_err(err)?;
        let receipt_raw = read_only_primary(view, &receipt_key)?;
        let progress_key = source_bootstrap_import_progress_key(generation).map_err(err)?;
        let progress_raw = read_only_primary(view, &progress_key)?;
        let budget_key = source_domain_budget_key(generation).map_err(err)?;
        let budget_raw = read_only_primary(view, &budget_key)?
            .ok_or_else(|| err("source domain budget absent"))?;
        let (budget_rev, budget) = SourceDomainBudget::decode(&budget_raw).map_err(err)?;
        if budget_rev > previous.index
            || budget.max_records != policy.maximum_records
            || budget.max_bytes != policy.maximum_bytes
            || budget.max_catalog_records != policy.catalog_baseline_max_records
            || budget.max_catalog_bytes != policy.catalog_baseline_max_bytes
        {
            return Err(err("source import budget differs from committed policy"));
        }
        let current_progress = if let Some(raw) = progress_raw.as_ref() {
            let (revision, progress) = SourceBootstrapImportProgress::decode(raw).map_err(err)?;
            progress.require_current(pending, policy).map_err(err)?;
            if revision > previous.index
                || progress.records != budget.used_records
                || progress.bytes != budget.used_bytes
            {
                return Err(err(
                    "source import progress differs from exact selected occupancy",
                ));
            }
            Some(progress)
        } else {
            if budget.used_records != 0
                || budget.used_bytes != 0
                || budget.used_catalog_records != 0
                || budget.used_catalog_bytes != 0
            {
                return Err(err("source import without original zero occupancy"));
            }
            None
        };
        selected.push((Family::Auxiliary, receipt_key.clone(), None));
        selected.push((Family::State, receipt_key, receipt_raw.clone()));
        selected.push((Family::Auxiliary, budget_key.clone(), None));
        selected.push((Family::State, budget_key.clone(), Some(budget_raw)));
        selected.push((Family::Auxiliary, progress_key.clone(), None));
        selected.push((Family::State, progress_key.clone(), progress_raw));
        let page_sha = page.commitment().map_err(err)?;
        if let Some(progress) = &current_progress {
            if page.ordinal.checked_add(1) == Some(progress.next_ordinal)
                && page_sha == progress.last_page_sha256
            {
                // The original shared receipt has already been checked by the root
                // owner. Reconsidering the very last exact page never repeats mutation.
                return Ok(Ok(SourceBootstrapPageAdmission {
                    selected,
                    writes: Vec::new(),
                    progress: progress.clone(),
                }));
            }
        }
        if receipt_raw.is_some() {
            return Ok(Err(RootActorRejection::Conflict));
        }
        let projected = match project_page(
            page,
            policy,
            current_progress.as_ref(),
            generation,
            applied.index,
        ) {
            Ok(rows) => rows,
            Err(rejection) => return Ok(Err(rejection)),
        };
        let Some(next) = budget.apply(&projected.deltas).map_err(err)? else {
            return Ok(Err(RootActorRejection::Capacity));
        };
        let mut writes = projected.rows;
        for (key, _) in &writes {
            // The ordered progress cursor excluded earlier pages. An existing
            // future key therefore contradicts the selected state.
            if read_only_primary(view, key)?.is_some() {
                return Err(err("source import canonical key already exists"));
            }
            selected.push((Family::State, key.clone(), None));
            selected.push((Family::Auxiliary, key.clone(), None));
        }
        let progress = SourceBootstrapImportProgress {
            pending_sha256: SourceBootstrapImportProgress::pending_sha256(pending).map_err(err)?,
            policy_sha256: page.policy_sha256,
            next_ordinal: page
                .ordinal
                .checked_add(1)
                .ok_or_else(|| err("source import ordinal exhausted"))?,
            records: next.used_records,
            bytes: next.used_bytes,
            last_relative_key: projected.last_relative_key,
            last_page_sha256: page_sha,
        };
        progress.require_current(pending, policy).map_err(err)?;
        let next_raw = next.encode(applied.index).map_err(err)?;
        if progress.next_ordinal == policy.initial_authority.pages
            && !crate::source::activation::check_final_page(
                self,
                catalog,
                applied,
                current_progress.as_ref(),
                &progress,
                &writes,
                (&budget_key, &next_raw),
            )?
        {
            return Ok(Err(RootActorRejection::Conflict));
        }
        writes.push((budget_key, next_raw));
        writes.push((progress_key, progress.encode(applied.index).map_err(err)?));
        Ok(Ok(SourceBootstrapPageAdmission {
            selected,
            writes,
            progress,
        }))
    }
}
#[cfg(test)]
mod restart_qualification;

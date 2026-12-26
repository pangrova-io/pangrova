//! Single selected snapshot scanner contributor for original source state.
//! Pending imported prefixes are structurally checked on reopen only; no
//! ordinary snapshot or qualification is emitted before signed completeness.
use meta_protocol::{
    root::directory::{self, RouteState, ScopeRoute, SECURITY_SOURCE_PUBLICATION_SCOPE as S},
    root::scope::{self, ScopeRecoveryPending},
    scope::recovery::release::{self, ScopeRecoveryQualified},
    snapshot::SnapshotManifest,
    source::bootstrap::import::{self, PendingSourceImportProof, SourceBootstrapImportProgress},
    source::bootstrap::receipt::{self, SourceBootstrapReceipt},
    source::budget::{self, SourceDomainBudget},
    source::catalog::CatalogCell,
    source::policy::{self, SourceScopePolicy},
    source::publication::{SourceRelativeRecord, SourceRelativeValue},
    source::qualification::{self, InstallCatalogConfigQualification},
    state::{self, RelativeValue, ValidatedRelativeRecord},
    storage::{max_encoded_envelope_bytes, PersistedLogId},
    watch::WatchClosure,
};
use meta_state_machine::source::snapshot::{SourceSnapshotContext, SourceSnapshotProof};
use meta_storage::{Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn read(view: &ReadView<'_>, key: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
    view.read(Family::State, &key).map_err(err)
}
fn need(view: &ReadView<'_>, key: Vec<u8>) -> io::Result<Vec<u8>> {
    read(view, key)?.ok_or_else(|| err("selected source scope required record missing"))
}
fn prior(rev: u64, id: PersistedLogId) -> io::Result<()> {
    if rev == 0 || rev > id.index {
        return Err(err("source scope record outside selected applied"));
    }
    Ok(())
}
pub(in crate::replica) struct SourceGeneration<'a, 'b> {
    policy: SourceScopePolicy,
    budget: SourceDomainBudget,
    pending: Option<ScopeRecoveryPending>,
    progress: Option<SourceBootstrapImportProgress>,
    receipt: Option<SourceBootstrapReceipt>,
    full: Option<(SourceSnapshotContext<'a, 'b>, SourceSnapshotProof)>,
    prefix: Option<PendingSourceImportProof>,
    baseline_through: u64,
    allow_partial_reopen: bool,
}
impl<'a, 'b> SourceGeneration<'a, 'b> {
    pub(in crate::replica) fn load(
        view: &'a ReadView<'b>,
        g: u64,
        manifest: &SnapshotManifest,
        provider: &'a rustls::crypto::CryptoProvider,
        allow_partial_reopen: bool,
    ) -> io::Result<Option<Self>> {
        let route = read(view, directory::scope_key(g, S).map_err(err)?)?;
        let policy = read(view, policy::source_scope_policy_key(g).map_err(err)?)?;
        let (Some(route), Some(raw)) = (route.as_ref(), policy.as_ref()) else {
            if route.is_some() || policy.is_some() {
                return Err(err("source policy and directory cardinality mismatch"));
            }
            return Ok(None);
        };
        let id = manifest
            .last_applied
            .ok_or_else(|| err("source scope missing applied"))?;
        let route = ScopeRoute::decode(route).map_err(err)?;
        prior(route.directory_revision, id)?;
        if route.stable_scope_id != S
            || route.home_group_id != manifest.group_id
            || route.cluster_incarnation != manifest.cluster_incarnation
            || route.transfer_id.is_some()
        {
            return Err(err("source directory exact scope placement mismatch"));
        }
        let (pr, policy) = SourceScopePolicy::decode(raw).map_err(err)?;
        prior(pr, id)?;
        let (br, budget) = SourceDomainBudget::decode(&need(
            view,
            budget::source_domain_budget_key(g).map_err(err)?,
        )?)
        .map_err(err)?;
        prior(br, id)?;
        let expected = policy.domain_budget().map_err(err)?;
        if (
            budget.max_records,
            budget.max_bytes,
            budget.max_catalog_records,
            budget.max_catalog_bytes,
        ) != (
            expected.max_records,
            expected.max_bytes,
            expected.max_catalog_records,
            expected.max_catalog_bytes,
        ) {
            return Err(err(
                "source committed domain budget differs from immutable scope policy",
            ));
        }
        let (cr, clock) =
            state::decode_clock(&need(view, state::clock_key(g, S).map_err(err)?)?).map_err(err)?;
        prior(cr, id)?;
        let progress = read(
            view,
            import::source_bootstrap_import_progress_key(g).map_err(err)?,
        )?
        .map(|raw| {
            let (r, p) = SourceBootstrapImportProgress::decode(&raw).map_err(err)?;
            prior(r, id)?;
            Ok::<_, io::Error>(p)
        })
        .transpose()?;
        let receipt = read(view, receipt::source_bootstrap_receipt_key(g).map_err(err)?)?
            .map(|raw| SourceBootstrapReceipt::decode(&raw))
            .transpose()
            .map_err(err)?;
        let pending = match route.state {
            RouteState::Provisioning => {
                let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(p) =
                    meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&need(
                        view,
                        scope::scope_recovery_pending_key(g).map_err(err)?,
                    )?)
                    .map_err(err)?
                else {
                    return Err(err("source provisioning lacks exact scope recovery kind"));
                };
                if p.route != route.binding().map_err(err)? || !p.created.at_or_before(id) {
                    return Err(err("source import pending route mismatch"));
                }
                Some(p)
            }
            RouteState::Active => None,
            _ => return Err(err("unsupported source snapshot route transition")),
        };
        if pending.is_none() && receipt.is_none() {
            return Err(err(
                "active source missing original signed bootstrap provenance",
            ));
        }
        let complete = receipt.is_some();
        let mut baseline_through = 0;
        if let Some(r) = &receipt {
            if !r.admitted.at_or_before(id)
                || r.evidence.pending.route != route.binding().map_err(err)?
            {
                return Err(err(
                    "source bootstrap provenance selected route/progress mismatch",
                ));
            }
            let p = pending.as_ref().unwrap_or(&r.evidence.pending);
            r.evidence.verify(p, &policy, id, provider).map_err(err)?;
            let progress = progress
                .as_ref()
                .ok_or_else(|| err("source complete proof missing progress"))?;
            if !progress.complete(p, &policy).map_err(err)? {
                return Err(err("source complete proof has incomplete signed pages"));
            }
            if pending.is_none() {
                let q = ScopeRecoveryQualified::decode(&need(
                    view,
                    release::scope_recovery_qualified_key(g, S).map_err(err)?,
                )?)
                .map_err(err)?;
                q.require_route(&route, id).map_err(err)?;
                if q.created != p.created || !r.admitted.at_or_before(q.activated) {
                    return Err(err("source bootstrap and activation original cut mismatch"));
                }
            }
            baseline_through = r.admitted.index;
        }
        // New native policy is structurally recognized, but no portable/current
        // source generation can claim original SDK proof before its actual
        // provider+root admission/physical closure are implemented.
        if read(
            view,
            meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?,
        )?
        .is_some()
        {
            return Err(err(
                "native proof policy requires actual qualified original provider closure",
            ));
        }
        let config = read(
            view,
            qualification::catalog_config_qualification_key(g).map_err(err)?,
        )?;
        if let Some(raw) = config.as_ref() {
            let (r, q) = InstallCatalogConfigQualification::decode(raw).map_err(err)?;
            prior(r, id)?;
            q.verify(&policy, provider).map_err(err)?;
        }
        if complete && config.is_none() {
            return Err(err(
                "complete source lacks signed catalog configuration qualification",
            ));
        }
        let full = if complete {
            let n = usize::try_from(budget.max_records).map_err(err)?;
            let b = usize::try_from(budget.max_bytes).map_err(err)?;
            let a = policy.activation_bounds().map_err(err)?;
            let refs = n
                .checked_mul(policy::MAX_SOURCE_SELECTED_RECORDS)
                .ok_or_else(|| err("source reference count bound overflow"))?
                .max(a.reference_records);
            let ref_bytes = n
                .checked_mul(policy::MAX_SOURCE_SELECTED_BYTES)
                .ok_or_else(|| err("source reference byte bound overflow"))?
                .max(a.reference_bytes);
            Some((
                SourceSnapshotContext::new(view, g, id, clock, provider, refs, ref_bytes)?,
                SourceSnapshotProof::new(n, b)?,
            ))
        } else {
            None
        };
        let prefix = pending.as_ref().map(|_| PendingSourceImportProof::new());
        Ok(Some(Self {
            policy,
            budget,
            pending,
            progress,
            receipt,
            full,
            prefix,
            baseline_through,
            allow_partial_reopen,
        }))
    }
    pub(in crate::replica) fn observe(
        &mut self,
        record: &SourceRelativeRecord,
        relative: &[u8],
        raw: &[u8],
        watch: &mut WatchClosure,
    ) -> io::Result<()> {
        if let Some(prefix) = &mut self.prefix {
            prefix.observe(relative, raw).map_err(err)?
        }
        if let Some((ctx, proof)) = &mut self.full {
            ctx.check(record)?;
            proof.observe(
                record,
                9usize
                    .checked_add(relative.len())
                    .and_then(|n| n.checked_add(raw.len()))
                    .ok_or_else(|| err("source row bytes overflow"))?,
            )?;
        }
        if let SourceRelativeValue::Catalog(CatalogCell::Current(c)) = &record.value {
            if self.full.is_some() {
                watch
                    .current_catalog_with_initial(
                        &c.name,
                        &c.incarnation,
                        c.revision,
                        c.commitment().map_err(err)?,
                        record.revision,
                        self.baseline_through,
                    )
                    .map_err(err)?;
            }
        }
        Ok(())
    }
    pub(in crate::replica) fn finish(self) -> io::Result<(u64, u64)> {
        if let Some(prefix) = self.prefix {
            let pending = self
                .pending
                .as_ref()
                .ok_or_else(|| err("partial proof missing selected pending"))?;
            let complete = prefix
                .finish(
                    pending,
                    &self.policy,
                    self.progress.as_ref(),
                    self.receipt.as_ref(),
                )
                .map_err(err)?;
            if !complete && !self.allow_partial_reopen {
                return Err(err(
                    "incomplete original source import cannot publish recoverable snapshot",
                ));
            }
        }
        if let Some((_, proof)) = self.full {
            if proof.finish()? != Some((self.budget.max_records, self.budget.max_bytes)) {
                return Err(err(
                    "source exact complete domain closure differs from committed bound",
                ));
            }
        }
        Ok((self.budget.max_records, self.budget.max_bytes))
    }
}
/// All source scope provenance slots are pre-reserved, even before import.
pub(in crate::replica) fn future_fixed(g: u64) -> io::Result<(u64, u64)> {
    let slots = [
        (
            receipt::source_bootstrap_receipt_key(g).map_err(err)?,
            max_encoded_envelope_bytes(receipt::MAX_RECEIPT_BYTES).map_err(err)?,
        ),
        (
            import::source_bootstrap_import_progress_key(g).map_err(err)?,
            import::max_encoded_progress_bytes().map_err(err)?,
        ),
        (
            qualification::catalog_config_qualification_key(g).map_err(err)?,
            max_encoded_envelope_bytes(qualification::MAX_CATALOG_CONFIG_QUALIFICATION_BYTES)
                .map_err(err)?,
        ),
        (
            meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?,
            max_encoded_envelope_bytes(
                meta_protocol::managed::policy::MAX_NATIVE_PROOF_POLICY_BYTES,
            )
            .map_err(err)?,
        ),
    ];
    let bytes = slots.into_iter().try_fold(0u64, |a, (k, v)| {
        a.checked_add(
            u64::try_from(
                k.len()
                    .checked_add(v)
                    .ok_or_else(|| err("source fixed bytes overflow"))?,
            )
            .map_err(err)?,
        )
        .ok_or_else(|| err("source fixed bytes overflow"))
    })?;
    Ok((4, bytes))
}
pub(in crate::replica) fn owns(rec: &ValidatedRelativeRecord) -> bool {
    matches!(&rec.value,RelativeValue::SourceAuthority(r) if !matches!(r.value,SourceRelativeValue::Budget(_)))
        || matches!(&rec.value,RelativeValue::SourceScope(r) if !matches!(r.value,policy::SourceScopeRelativeValue::Policy(_)))
}

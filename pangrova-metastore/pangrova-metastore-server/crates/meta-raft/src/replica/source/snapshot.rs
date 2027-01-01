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
    state,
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
/// Verify a retained SET against the exact immutable rows of this generation.
/// Archived operations are checked when their selected evidence is read.
pub(in crate::replica) fn require_session_assignment(
    view: &ReadView<'_>,
    generation: u64,
    receipt: &meta_protocol::source::publication::SourceAuthorityReceipt,
) -> io::Result<()> {
    use meta_protocol::source::{
        publication::SourceOutcome,
        session::{sql_head_key, sql_revision_key, SqlSessionCell},
    };
    let SourceOutcome::SqlSession {
        session_id,
        revision,
        assigned_property_rank: Some(_),
        ..
    } = &receipt.outcome
    else {
        return Ok(());
    };
    let head_key = sql_head_key(generation, *session_id).map_err(err)?;
    let revision_key = sql_revision_key(generation, *session_id, *revision).map_err(err)?;
    let (_, SqlSessionCell::Head(head)) =
        SqlSessionCell::decode(&need(view, head_key)?).map_err(err)?
    else {
        return Err(err("missing SQL session head for retained SET"));
    };
    let (applied, SqlSessionCell::Revision(row)) =
        SqlSessionCell::decode(&need(view, revision_key)?).map_err(err)?
    else {
        return Err(err("missing SQL session revision for retained SET"));
    };
    row.require_assignment_receipt(&head, applied, receipt)
        .map_err(|_| err("retained SET differs from its SQL session revision"))?;
    Ok(())
}

fn prior(rev: u64, id: PersistedLogId) -> io::Result<()> {
    if rev == 0 || rev > id.index {
        return Err(err("source scope record outside selected applied"));
    }
    Ok(())
}
/// Pending rows are still the immutable, ordered page prefix. The semantic
/// roster deliberately omits storage revisions, so prove their order while
/// scanning the selected primary records. Active rows can change independently.
struct PendingImport {
    pending: ScopeRecoveryPending,
    progress: Option<(u64, SourceBootstrapImportProgress)>,
    proof: PendingSourceImportProof,
    last_revision: u64,
    pages: u32,
}
impl PendingImport {
    fn observe(
        &mut self,
        record: &SourceRelativeRecord,
        relative: &[u8],
        raw: &[u8],
    ) -> io::Result<()> {
        if !matches!(record.value, SourceRelativeValue::Budget(_)) {
            if record.revision < self.last_revision
                || (self.pages == 0 && record.revision == self.last_revision)
            {
                return Err(err("source import row outside ordered page revisions"));
            }
            if record.revision > self.last_revision {
                self.pages = self
                    .pages
                    .checked_add(1)
                    .ok_or_else(|| err("source import page count overflow"))?;
                self.last_revision = record.revision;
            }
        }
        self.proof.observe(relative, raw).map_err(err)
    }
    fn finish(
        self,
        policy: &SourceScopePolicy,
        receipt: Option<&SourceBootstrapReceipt>,
    ) -> io::Result<bool> {
        if let Some((revision, progress)) = &self.progress {
            if self.last_revision != *revision || self.pages != progress.next_ordinal {
                return Err(err("source import page revisions disagree with progress"));
            }
        }
        self.proof
            .finish(
                &self.pending,
                policy,
                self.progress.as_ref().map(|(_, p)| p),
                receipt,
            )
            .map_err(err)
    }
}
pub(in crate::replica) struct SourceGeneration<'a, 'b> {
    policy: SourceScopePolicy,
    budget: SourceDomainBudget,
    receipt: Option<SourceBootstrapReceipt>,
    full: Option<(SourceSnapshotContext<'a, 'b>, SourceSnapshotProof)>,
    prefix: Option<PendingImport>,
    tenants: policy::ImmutableTenantRoster,
    baseline_through: u64,
    catalog_qualified_at: u64,
    imported_through: u64,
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
        if pr != route.directory_revision {
            return Err(err("source policy differs from scope creation revision"));
        }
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
            Ok::<_, io::Error>((r, p))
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
        // Provision writes policy and empty domain budget together. Each page
        // replaces the budget and progress in the same batch. Only an active
        // scope can subsequently charge live mutations against this budget.
        let domain_revision = progress.as_ref().map_or(pr, |(revision, _)| *revision);
        if br < domain_revision || (pending.is_some() && br != domain_revision) {
            return Err(err("source domain budget revision disagrees with import"));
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
            let (revision, progress) = progress
                .as_ref()
                .ok_or_else(|| err("source complete proof missing progress"))?;
            if *revision >= r.admitted.index {
                return Err(err("source bootstrap receipt must follow the final page"));
            }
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
                if q.created != p.created
                    || !r.admitted.at_or_before(q.activated)
                    || r.admitted.index >= q.activated.index
                {
                    return Err(err("source bootstrap and activation original cut mismatch"));
                }
                if br != domain_revision && br <= q.activated.index {
                    return Err(err("source domain budget changed before activation"));
                }
            }
            baseline_through = r.admitted.index;
        }
        // The fixed policy is not itself a grant or a recoverable installation. Both
        // witness rows and the disjoint global custody record must name the *same*
        // original post-activation cut. The source scanner checks their historical
        // actor enrollments, signatures and immutable catalog projections separately.
        use meta_protocol::source::publication::{self as published,SourceCell};
        let nk=meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?;
        let ck=published::native_global_name_custody_key(g).map_err(err)?;
        let installed = match (read(view,nk)?,read(view,ck)?){
            (None,None)=>false,
            (Some(raw),Some(custody)) if complete && pending.is_none()=>{
                let (nr,_)=meta_protocol::managed::policy::SignedNativeProofPolicy::decode(&raw).map_err(err)?;
                let (cr,SourceCell::NativeNameCustody(c))=SourceCell::decode(&custody).map_err(err)? else{return Err(err("invalid native global custody kind"));};
                let (or,SourceCell::NativeOriginInspection(o))=SourceCell::decode(&need(view,published::native_origin_inspection_key(g).map_err(err)?)?).map_err(err)? else{return Err(err("missing native original reservation"));};
                let (fr,SourceCell::NativeFreshOrigin(f))=SourceCell::decode(&need(view,published::native_fresh_origin_key(g).map_err(err)?)?).map_err(err)? else{return Err(err("missing independently reconciled fresh allocation"));};
                if nr<=baseline_through || o.reserved_at.index<=baseline_through || or!=o.current_revision() || fr!=f.at.index || cr!=c.changed_at.index{return Err(err("native enrollments must follow actual source bootstrap"));}
                // A rotated writer postdates the original empty allocation. The complete
                // source scanner checks the entire chain against the first signed cut.
                prior(nr, id)?;
                true
            }
            _=>return Err(err("partial or pre-activation native policy/custody installation")),
        };
        let config = read(
            view,
            qualification::catalog_config_qualification_key(g).map_err(err)?,
        )?;
        let config_revision = if let Some(raw) = config.as_ref() {
            let (r, q) = InstallCatalogConfigQualification::decode(raw).map_err(err)?;
            prior(r, id)?;
            if r < pr {
                return Err(err(
                    "catalog configuration qualification predates source policy",
                ));
            }
            if progress
                .as_ref()
                .is_some_and(|(revision, _)| r >= *revision)
            {
                return Err(err(
                    "source import requires prior catalog configuration qualification",
                ));
            }
            q.verify(&policy, provider).map_err(err)?;
            r
        } else if progress.is_some() {
            // Every imported page requires qualification, even while the
            // separately signed bootstrap receipt is still pending.
            return Err(err(
                "source import progress lacks signed catalog configuration qualification",
            ));
        } else {
            pr
        };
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
            let mut context = SourceSnapshotContext::new(view, g, id, clock, provider, refs, ref_bytes)?;
            if installed {
                context.require_native_install()?;
            }
            Some((context, SourceSnapshotProof::new(n, b)?))
        } else {
            None
        };
        let prefix = pending.map(|pending| PendingImport {
            pending,
            progress,
            proof: PendingSourceImportProof::new(),
            last_revision: config_revision,
            pages: 0,
        });
        Ok(Some(Self {
            policy,
            budget,
            receipt,
            full,
            prefix,
            tenants: policy::ImmutableTenantRoster::default(),
            baseline_through,
            catalog_qualified_at: config_revision,
            imported_through: domain_revision,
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
        // Tenant policy has no live writer. A later domain charge for a
        // session or role cannot legitimize a rewritten tenant authority.
        if matches!(
            record.value,
            SourceRelativeValue::Acl(meta_protocol::source::acl::AclCell::Tenant(_))
        ) && (record.revision <= self.catalog_qualified_at
            || record.revision > self.imported_through)
        {
            return Err(err("tenant authority revision outside signed import"));
        }
        if let Some(prefix) = &mut self.prefix {
            prefix.observe(record, relative, raw)?;
        } else {
            self.tenants.observe(record, relative, raw).map_err(err)?;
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
            let complete = prefix.finish(&self.policy, self.receipt.as_ref())?;
            if !complete && !self.allow_partial_reopen {
                return Err(err(
                    "incomplete original source import cannot publish recoverable snapshot",
                ));
            }
        } else {
            // Never rebuild the initial import from live, mutable rows.
            // The witness alone is untrusted. Only the independently verified
            // original root can authenticate the selected tenant subset.
            let receipt = self
                .receipt
                .ok_or_else(|| err("active source missing signed roster"))?;
            if self.tenants.commitment(receipt.initial_rows_sha256)
                != self.policy.initial_authority.semantic_roster_sha256
            {
                return Err(err("active tenant roster differs from signed import"));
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

#[cfg(test)]
mod reopen;

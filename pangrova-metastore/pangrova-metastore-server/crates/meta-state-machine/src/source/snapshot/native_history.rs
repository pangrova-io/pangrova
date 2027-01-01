// SPDX-License-Identifier: Apache-2.0
//! Snapshot-only evidence. Build the unique writer chain once per pinned image
//! and require every retained policy row to be reachable from its original witness.
use super::*;
use meta_protocol::coordinator;
use meta_protocol::managed::{
    format::ManagedFormatJournal,
    names::NativeNameCustody,
    policy::{native_proof_policy_key, SignedNativeProofPolicy},
};

type Commitment = [u8; 32];

struct Term {
    installed: u64,
    retired: Option<PersistedLogId>,
    policy: SignedNativeProofPolicy,
}

#[derive(Default)]
pub(super) struct NativeHistory {
    terms: BTreeMap<Commitment, Term>,
}

impl SourceSnapshotContext<'_, '_> {
    /// Check the selected installation even before the scanner visits the
    /// global custody row. Subsequent row checks share this same pinned proof.
    pub fn require_native_install(&mut self) -> io::Result<()> {
        self.native_writer_history().map(|_| ())
    }

    fn native_writer_history(&mut self) -> io::Result<&NativeHistory> {
        if self.native_history.is_none() {
            self.native_history = Some(self.load_native_history()?);
        }
        self.native_history.as_ref().ok_or_else(|| err("missing native writer history"))
    }

    fn load_native_history(&mut self) -> io::Result<NativeHistory> {
        use meta_protocol::{root::genesis, source::policy};
        let g = self.generation;
        let (revision, current) = SignedNativeProofPolicy::decode(
            &self.raw(&native_proof_policy_key(g).map_err(err)?)?,
        ).map_err(err)?;
        let SourceCell::NativeFreshOrigin(fresh) =
            self.source(source::native_fresh_origin_key(g).map_err(err)?)?
        else { return Err(err("missing original fresh witness")); };
        let SourceCell::NativeOriginInspection(origin) =
            self.source(source::native_origin_inspection_key(g).map_err(err)?)?
        else { return Err(err("missing original physical witness")); };
        let SourceCell::NativeNameCustody(custody) =
            self.source(source::native_global_name_custody_key(g).map_err(err)?)?
        else { return Err(err("missing global name custody")); };
        let marker = genesis::RootGenesisCommitment::decode(&crate::preimage::need(
            self.view, Family::HardState, genesis::ROOT_GENESIS_KEY,
        )?).map_err(err)?;
        let (_, scope) = policy::SourceScopePolicy::decode(
            &self.raw(&policy::source_scope_policy_key(g).map_err(err)?)?,
        ).map_err(err)?;
        let first = &origin.original.qualification;
        let mut sha = first.body.commitment().map_err(err)?;
        let active = current.body.commitment().map_err(err)?;
        let mut history = NativeHistory::default();
        let mut previous: Option<Box<meta_protocol::managed::origin::NativePriorPolicy>> = None;
        loop {
            if history.terms.contains_key(&sha) {
                return Err(err("native writer succession cycle"));
            }
            let prior = if sha == active {
                None
            } else {
                let key = source::native_prior_policy_key(g, sha).map_err(err)?;
                let SourceCell::NativePriorPolicy(p) = self.source(key)? else {
                    return Err(err("missing exact predecessor policy"));
                };
                if p.retired_at.index > revision || !p.retired_at.at_or_before(self.applied_log)
                    || !p.custody_changed_at.at_or_before(custody.changed_at)
                    || (p.custody_changed_at == custody.changed_at
                        && p.custody_sha256 != custody.commitment().map_err(err)?)
                {
                    return Err(err("native writer succession custody differs"));
                }
                Some(p)
            };
            let (installed, policy) = prior.as_ref()
                .map_or((revision, &current), |p| (p.installed_revision, &p.policy));
            if installed > self.applied || policy.body.commitment().map_err(err)? != sha {
                return Err(err("invalid native writer term"));
            }
            policy.verify(self.provider, marker.operator_signer_sha256, &scope,
                &policy.body.root_route, &policy.body.source_route).map_err(err)?;
            if let Some(old) = &previous {
                old.require_successor(policy, installed).map_err(err)?;
                let at = old.retired_at;
                if let Some(next) = &prior {
                    if !at.at_or_before(next.retired_at)
                        || !old.custody_changed_at.at_or_before(next.custody_changed_at)
                        || (old.custody_changed_at == next.custody_changed_at
                            && old.custody_sha256 != next.custody_sha256)
                    {
                        return Err(err("native policy history goes backwards"));
                    }
                }
                let next = self.native_historical_actor(&policy.body.writer, at)?;
                let observer = self.native_historical_actor(&policy.body.observer, at)?;
                let admin = self.historical_actor(RootActorRole::Administrator,
                    origin.original.administrator_certificate_sha256,
                    origin.original.administrator_enrollment_revision, at)?;
                let key = directory::actor_enrollment_key(g, old.policy.body.writer.certificate_sha256)
                    .map_err(err)?;
                let (revoked, former) = RootActorEnrollment::decode(&self.raw(&key)?).map_err(err)?;
                let identity = coordinator::CoordinatorIdentity {
                    coordinator_id: former.logical_id.clone(),
                    incarnation: former.process_incarnation.clone(),
                };
                let key = coordinator::retired_key(g, &identity).map_err(err)?;
                let raw = self.optional_family_raw(Family::Auxiliary, &key)?
                    .ok_or_else(|| err("missing retired native writer incarnation"))?;
                let retirement = coordinator::RetiredCoordinatorIdentity::decode(&raw).map_err(err)?;
                if retirement.fence.identity != identity
                    || retirement.certificate_sha256 != old.policy.body.writer.certificate_sha256
                    || retirement.retired_revision <= old.policy.body.writer.enrollment_revision
                    || retirement.retired_revision >= installed
                    || former.active || revoked <= old.installed_revision || revoked >= installed
                    || former.role != RootActorRole::Coordinator || next.role != RootActorRole::Coordinator
                    || observer.role != RootActorRole::Coordinator
                    || former.logical_id != next.logical_id || former.process_incarnation == next.process_incarnation
                    || admin.process_incarnation == next.process_incarnation
                    || admin.process_incarnation == observer.process_incarnation
                    || next.process_incarnation == observer.process_incarnation
                {
                    return Err(err("native writer was not replaced by its enrolled successor"));
                }
            } else {
                if prior.as_ref().is_some_and(|p| p.custody_changed_at.index < installed) {
                    return Err(err("native predecessor custody predates its first install"));
                }
                fresh.require_install(&origin, policy, installed, &custody, self.applied_log)
                    .map_err(err)?;
            }
            history.terms.insert(sha, Term {
                installed, retired: prior.as_ref().map(|p| p.retired_at), policy: policy.clone(),
            });
            let Some(p) = prior else { break };
            sha = p.successor_sha256;
            previous = Some(p);
        }
        Ok(history)
    }

    pub(super) fn check_native_predecessor(
        &mut self,
        row: &meta_protocol::managed::origin::NativePriorPolicy,
        revision: u64,
    ) -> io::Result<()> {
        let sha = row.policy.body.commitment().map_err(err)?;
        let term = self.native_writer_history()?.terms.get(&sha)
            .ok_or_else(|| err("orphaned native policy predecessor"))?;
        if revision != row.retired_at.index || term.retired != Some(row.retired_at)
            || term.installed != row.installed_revision || term.policy != row.policy
        {
            return Err(err("native policy history changed"));
        }
        Ok(())
    }

    pub(super) fn native_policy_for_custody(
        &mut self, custody: &NativeNameCustody,
    ) -> io::Result<(u64, SignedNativeProofPolicy)> {
        let at = custody.changed_at;
        self.native_writer_history()?.terms.values().find(|term|
            term.installed <= at.index && term.retired.is_none_or(|r| at.index < r.index && at.at_or_before(r))
        ).map(|term| (term.installed, term.policy.clone()))
            .ok_or_else(|| err("native custody outside an installed writer term"))
    }

    pub(super) fn policy_for_original(
        &mut self, journal: &ManagedFormatJournal,
    ) -> io::Result<(u64, SignedNativeProofPolicy)> {
        let namespace = &journal.write.proof_namespace;
        let term = self.native_writer_history()?.terms.get(&namespace.signed_policy_sha256)
            .ok_or_else(|| err("missing native journal writer policy"))?;
        let at = journal.current_applied();
        let terminal = matches!(journal.phase,
            ManagedFormatJournalPhase::Accepted { .. } | ManagedFormatJournalPhase::Aborted { .. });
        if !covers_journal(term.installed, term.retired, journal.created, at, terminal)
            || term.policy.body.namespace(term.policy.original.clone()).map_err(err)? != *namespace
        {
            return Err(err("native original journal outside its writer term"));
        }
        Ok((term.installed, term.policy.clone()))
    }
}

fn covers_journal(
    installed: u64,
    retired: Option<PersistedLogId>,
    created: PersistedLogId,
    at: PersistedLogId,
    terminal: bool,
) -> bool {
    created.index > installed && created.at_or_before(at)
        && retired.is_none_or(|r| terminal && at.index < r.index && at.at_or_before(r))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_writer_only_covers_a_terminal_original_strictly_inside_its_term() {
        let cut = |index| PersistedLogId { term: 2, node_id: 1, index };
        let retired = Some(cut(20));
        assert!(covers_journal(10, None, cut(11), cut(18), false));
        assert!(covers_journal(10, retired, cut(11), cut(19), true));
        assert!(!covers_journal(10, retired, cut(11), cut(19), false));
        assert!(!covers_journal(10, retired, cut(10), cut(19), true));
        assert!(!covers_journal(10, retired, cut(11), cut(20), true));
        assert!(!covers_journal(10, retired, cut(21), cut(22), true));
        assert!(!covers_journal(10, retired, cut(11), PersistedLogId { term: 3, ..cut(19) }, true));
    }
}

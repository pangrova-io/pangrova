//! Recovery authority is derived from the committed SQL admission and the
//! current execution anchor in the exact custody transaction.
use super::*;
use meta_protocol::{
    coordinator::{self, CoordinatorMembershipCell},
    journal::{
        acceptance::{self, QueryJournalIdempotency, QueryJournalRecord},
        provider::{query_journal_provider_key, QueryJournalProviderAuthority},
    },
    shuffle::{
        proof::{Change, Proof},
        registration::REQUIRED_FEATURES,
    },
    state::OwnerIndex,
};
use sha2::{Digest as _, Sha256};

pub struct Evidence {
    pub event: [u8; 16],
    pub admission: Digest,
    pub revision: u64,
    pub root: Option<Digest>,
    pub page: Option<Vec<u8>>,
    pub expires: InstantValue,
    pub recovery: u8,
    pub terminal: bool,
    pub roster: Digest,
    pub recoverable: bool,
}

fn expired_original(anchor: &AnchorState, observed: InstantValue) -> bool {
    !anchor.retired
        && !anchor.shuffle_sealed
        && anchor.recovery_drain_state == 0
        && anchor.quality_parent.is_none()
        && anchor.query_tenant.is_some()
        && !anchor.coordinator_work_pending()
        && anchor.anchor.expires_at <= observed
}

fn original_checkpoint(anchor: &AnchorState, proof: &Proof) -> bool {
    let old = &anchor.anchor;
    proof.recoverable
        && !proof.issuances.is_empty()
        && proof.owner.query == old.execution_id
        && proof.owner.id == old.owner_id
        && proof.owner.incarnation == old.owner_incarnation
        && u64::try_from(old.fencing_token) == Ok(proof.owner.token)
        && proof
            .issuances
            .iter()
            .all(|v| v.owner_token == proof.owner.token)
}

/// Select only an expired original read whose entire dispatched roster is
/// accounted for. Both exact observation and the single-owner CAS call this
/// against their pinned anchor and matching reverse index. It grants no lease.
pub fn resumable_shuffle(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    anchor: &AnchorState,
    observed: InstantValue,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    if !expired_original(anchor, observed) {
        return Ok(false);
    }
    let mut selected = Selection {
        view,
        g: generation,
        before: applied,
        at: observed,
        batch,
    };
    if !selected.resumable_proof(anchor)?
        || !crate::source::shuffle_readers_clear(view, generation, applied, &anchor.anchor)?
    {
        return Ok(false);
    }
    crate::execution::shuffle_drained(view, generation, applied, anchor, batch)
}

pub(super) fn admission_digest(accepted: &acceptance::QueryJournalAcceptance) -> Digest {
    let mut h = Sha256::new();
    h.update(b"PANGROVA-META-SHUFFLE-ADMISSION-V1\0");
    for name in [&accepted.subject.tenant, &accepted.subject.principal] {
        h.update((name.len() as u32).to_be_bytes());
        h.update(name.as_bytes());
    }
    h.update(accepted.idempotency_key_sha256);
    h.update(accepted.request_fingerprint);
    h.finalize().into()
}

impl Selection<'_, '_, '_> {
    pub(super) fn accepted_read(
        &mut self,
        query: &str,
        anchor: &AnchorState,
    ) -> io::Result<Option<QueryJournalRecord>> {
        let Some(raw) = self.get(query_journal_provider_key(self.g))? else {
            return Ok(None);
        };
        let (cut, config) = QueryJournalProviderAuthority::decode(&raw).map_err(err)?;
        prior(cut, self.before.index)?;
        let max = config.policy.maximum_event_bytes;
        let Some(raw) = self.get(acceptance::query_acceptance_key(self.g, query))? else {
            return Ok(None);
        };
        let (cut, journal) = QueryJournalRecord::decode(&raw, max).map_err(err)?;
        prior(cut, self.before.index)?;
        journal.require_at(self.before).map_err(err)?;
        let Some(accepted) = journal.accepted() else {
            return Ok(None);
        };
        if !matches!(&journal,QueryJournalRecord::Accepted{write_commit:None,custody,..} if custody.frames().is_empty())
            || accepted.original_owner.execution_id != query
            || anchor.query_tenant.as_ref() != Some(&accepted.subject.tenant)
        {
            return Ok(None);
        }
        let index = QueryJournalIdempotency::for_record(&journal, max).map_err(err)?;
        let key = acceptance::query_idempotency_key(
            self.g,
            &index.principal,
            index.idempotency_key_sha256,
        )
        .map_err(err)?;
        if self.capture(Family::Auxiliary, &key)?.as_ref() != Some(&index.encode(cut).map_err(err)?)
        {
            return Err(err(
                "shuffle admission primary and idempotency index differ",
            ));
        }
        Ok(Some(journal))
    }

    fn resumable_proof(&mut self, anchor: &AnchorState) -> io::Result<bool> {
        use meta_protocol::source::{
            query::{admission_key, OriginalQueryAdmission, QueryOrigin},
            subject::source_subject_key,
        };
        let old = &anchor.anchor;
        let id = &old.execution_id;
        let Some(Row::Proof(p, _)) = self.row(Key::Proof(id))? else {
            return Ok(false);
        };
        if !original_checkpoint(anchor, &p) {
            return Ok(false);
        }
        let Some(scope) = self.scope(id)? else {
            return Ok(false);
        };
        if scope.owner != p.owner
            || scope.book.phase != meta_protocol::shuffle::ledger::ACTIVE
            || scope.book.root == [0; 32]
            || !matches!(
                self.row(Key::Page(id, scope.book.root))?,
                Some(Row::Page(_))
            )
            || !matches!(
                self.row(Key::ProofPage(id, p.root))?,
                Some(Row::ProofPage(_))
            )
        {
            return Ok(false);
        }
        let Some(journal) = self.accepted_read(id, anchor)? else {
            return Ok(false);
        };
        let Some(accepted) = journal.active_accepted() else {
            return Ok(false);
        };
        let original = &accepted.original_owner;
        if !accepted.explicit_key
            || accepted.assignment_statement_sha256.is_some()
            || original.owner_id != old.owner_id
            || original.owner_incarnation != old.owner_incarnation
            || original.fence != old.fencing_token
            || p.event != accepted.accepted.event_id
            || p.admission != admission_digest(accepted)
        {
            return Ok(false);
        }
        let Some(raw) = self.get(admission_key(self.g, id.as_bytes()))? else {
            return Ok(false);
        };
        let (cut, admission) = OriginalQueryAdmission::decode(&raw).map_err(err)?;
        prior(cut, self.before.index)?;
        if admission.origin != QueryOrigin::Ordinary
            || journal.require_original_admission(&admission).is_err()
            || self
                .get(source_subject_key(self.g, id.as_bytes()))?
                .is_some()
        {
            return Ok(false);
        }
        self.prior_drained(&p.owner, &p, Some(anchor))
    }

    pub(super) fn coordinator(
        &mut self,
        auth: &Authority,
        certificate: Digest,
        owner: &Owner,
        limits: MembershipLimits,
    ) -> Plan<InstantValue> {
        if auth.actor != owner.id
            || auth.process != owner.incarnation
            || auth.namespace != Digest::from(Sha256::digest(owner.query.as_bytes()))
        {
            return Ok(Err(Refusal::Permission));
        }
        let k = Key::Namespace.encode(self.g).map_err(err)?;
        let Some(raw) = self.view.read(Family::State, &k).map_err(err)? else {
            return Ok(Err(Refusal::Permission));
        };
        self.batch
            .compare_shared(Family::State, &k, Some(&raw))
            .map_err(err)?;
        let k = coordinator::member_key(self.g, &owner.id).map_err(err)?;
        let Some(bytes) = self.view.read(Family::State, &k).map_err(err)? else {
            return Ok(Err(Refusal::Permission));
        };
        let (rev, cell) = CoordinatorMembershipCell::decode(&bytes).map_err(err)?;
        prior(rev, self.before.index)?;
        let fence = &cell.member.fence;
        if fence.identity.coordinator_id != owner.id
            || fence.identity.incarnation != owner.incarnation
        {
            return Ok(Err(Refusal::Permission));
        }
        let k = state::route_key(self.g, &auth.execution.scope_id).map_err(err)?;
        let Some(raw) = self.view.read(Family::State, &k).map_err(err)? else {
            return Ok(Err(Refusal::StaleRoute));
        };
        let (_, _, version) = state::decode_route(&raw).map_err(err)?;
        let authority = crate::execution::authorize(
            self.view,
            self.g,
            self.before,
            &auth.execution,
            version,
            fence,
            certificate,
            meta_protocol::root::directory::RootActorRole::Coordinator,
            auth.enrollment,
            self.at,
            false,
            self.batch,
            limits,
            REQUIRED_FEATURES | acceptance::FEATURE_QUERY_JOURNAL,
        )?;
        Ok(authority
            .map(|v| v.membership_expiry)
            .map_err(|_| Refusal::Permission))
    }

    pub(super) fn evidence(
        &mut self,
        owner: &Owner,
        requested: Option<Digest>,
        coordinator: Option<(&Authority, Digest, InstantValue)>,
    ) -> Plan<Evidence> {
        let Some(raw) = self.get(state::authoritative_anchor_key(self.g, &owner.query))? else {
            return Ok(Err(Refusal::Permission));
        };
        let (rev, anchor) = AnchorState::decode(&raw).map_err(err)?;
        prior(rev, self.before.index)?;
        if !owner.live(&anchor, self.at) || anchor.recovery_drain_state > 1 {
            return Ok(Err(Refusal::Permission));
        }
        let key = state::authoritative_owner_index_key(
            self.g,
            &owner.id,
            &owner.incarnation,
            &owner.query,
        )
        .map_err(err)?;
        let reverse = self
            .capture(Family::Auxiliary, &key)?
            .ok_or_else(|| err("missing shuffle authority owner index"))?;
        let (cut, index) = OwnerIndex::decode(&reverse).map_err(err)?;
        if cut != rev
            || index.token != anchor.anchor.fencing_token
            || index.version != anchor.version
        {
            return Err(err("shuffle authority owner index mismatch"));
        }
        let Some(journal) = self.accepted_read(&owner.query, &anchor)? else {
            return Ok(Err(Refusal::Permission));
        };
        let terminal = journal.terminal() || anchor.shuffle_sealed;
        if journal.active_accepted().is_none()
            && !(terminal && coordinator.is_some() && anchor.recovery_drain_state == 1)
        {
            return Ok(Err(Refusal::Permission));
        }
        let Some(accepted) = journal.accepted() else {
            return Ok(Err(Refusal::Permission));
        };
        let original = &accepted.original_owner;
        let recovery = anchor.recovery_drain_state;
        let mut expires = anchor.anchor.expires_at;
        if let Some((auth, cert, limit)) = coordinator {
            expires = expires.min(limit);
            if recovery == 0
                && (original.owner_id != owner.id
                    || original.owner_incarnation != owner.incarnation
                    || original.fence != anchor.anchor.fencing_token
                    || original.coordinator_certificate_sha256 != cert
                    || original.coordinator_enrollment_revision != auth.enrollment)
            {
                return Ok(Err(Refusal::Permission));
            }
        } else if recovery != 1 {
            return Ok(Err(Refusal::Permission));
        }
        if recovery == 1
            && (original.fence >= anchor.anchor.fencing_token || !accepted.explicit_key)
        {
            return Ok(Err(Refusal::Permission));
        }
        let event = accepted.accepted.event_id;
        let admission = admission_digest(accepted);
        let (revision, root, roster, recoverable) = match self.record(Key::Proof(&owner.query))? {
            Some(record) => {
                let Row::Proof(p, _) = record.row else {
                    return Err(err("invalid shuffle proof row"));
                };
                if p.event != event
                    || p.admission != admission
                    || p.owner.token > owner.token
                    || (p.owner.token == owner.token && p.owner != *owner)
                {
                    return Ok(Err(Refusal::Conflict));
                }
                if recovery == 1
                    && (!p.recoverable
                        || (p.owner.token < owner.token && !self.prior_drained(owner, &p, None)?))
                {
                    return Ok(Err(Refusal::Permission));
                }
                (
                    record.revision,
                    Some(p.root),
                    Digest::from(Sha256::digest(p.roster().map_err(err)?)),
                    p.recoverable,
                )
            }
            None => (0, None, [0; 32], false),
        };
        let page = if let Some(digest) = requested {
            if root.is_none() {
                return Ok(Err(Refusal::Permission));
            }
            let Some(Row::ProofPage(v)) = self.row(Key::ProofPage(&owner.query, digest))? else {
                return Ok(Err(Refusal::Conflict));
            };
            Some(v.data)
        } else {
            None
        };
        Ok(Ok(Evidence {
            event,
            admission,
            revision,
            root,
            page,
            expires,
            recovery,
            terminal,
            roster,
            recoverable,
        }))
    }

    pub(super) fn publish_proof(
        &mut self,
        change: &Change,
        auth: &Authority,
        cert: Digest,
        operation: [u8; 16],
        writes: &mut Vec<Row>,
    ) -> Plan<Option<Allocation>> {
        let p = &change.proof;
        let current = match self.evidence(&p.owner, None, Some((auth, cert, auth.deadline)))? {
            Ok(v) => v,
            Err(r) => return Ok(Err(r)),
        };
        if current.terminal
            || p.event != current.event
            || p.admission != current.admission
            || p.expected != current.revision
            || (p.expected == 0 && current.recovery != 0)
        {
            return Ok(Err(Refusal::Conflict));
        }
        let query = &p.owner.query;
        let existing = self.row(Key::ProofPage(query, p.root))?;
        if let Some(page) = &change.page {
            if let Some(row) = existing {
                return Ok(if row == Row::ProofPage(page.clone()) {
                    Ok(None)
                } else {
                    Err(Refusal::Conflict)
                });
            }
            for child in page.children().map_err(err)? {
                if self.row(Key::ProofPage(query, child))?.is_none() {
                    return Ok(Err(Refusal::Conflict));
                }
            }
            writes.push(Row::ProofPage(page.clone()));
        } else {
            if existing.is_none() {
                return Ok(Err(Refusal::Conflict));
            }
            let previous = match self.row(Key::Proof(&p.owner.query))? {
                None => None,
                Some(Row::Proof(v, _)) => Some(v),
                _ => return Err(err("invalid shuffle proof")),
            };
            if !self.windows(p, previous.as_ref())? {
                return Ok(Err(Refusal::Conflict));
            }
            writes.push(Row::Proof(p.clone(), operation));
        }
        Ok(Ok(None))
    }
}

/// A reserved window is not authorization to send. Worker dispatch also
/// requires the committed cohort to include its exact, still open seal.
pub(crate) fn dispatched(
    view: &ReadView<'_>,
    g: u64,
    previous: u64,
    query: &str,
    issued: &meta_protocol::shuffle::proof::Issuance,
) -> io::Result<bool> {
    let key = Key::Proof(query).encode(g).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(false);
    };
    let record = validate_relative_record(false, &key[9..], &raw).map_err(err)?;
    prior(record.revision, previous)?;
    let Row::Proof(proof, _) = record.row else {
        return Err(err("shuffle proof identity"));
    };
    Ok(!issued.exited
        && proof.owner.token == issued.owner_token
        && proof.issuances.contains(issued))
}

impl Selection<'_, '_, '_> {
    fn windows(
        &mut self,
        p: &meta_protocol::shuffle::proof::Proof,
        previous: Option<&meta_protocol::shuffle::proof::Proof>,
    ) -> io::Result<bool> {
        use meta_protocol::task::window::{
            execution_roots_range, task_window_root_key, TaskWindowRoot, TaskWindowState,
        };
        use meta_storage::{ScanStart, StateFamily};
        let old = previous.map_or(&[][..], |v| v.issuances.as_slice());
        if old.len() > p.issuances.len() || previous.is_some_and(|v| v.recoverable != p.recoverable)
        {
            return Ok(false);
        }
        if previous.is_none() && p.recoverable {
            let (lo, hi) = execution_roots_range(self.g, &p.owner.query).map_err(err)?;
            let page = self
                .view
                .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
                .map_err(err)?
                .next_page(1, TaskWindowRoot::max_encoded_bytes().map_err(err)? + 1024)
                .map_err(err)?;
            return Ok(p.issuances.is_empty() && !page.has_more && page.records.is_empty());
        }
        for (index, issued) in p.issuances.iter().enumerate() {
            if let Some(prior) = old.get(index) {
                if prior == issued {
                    continue;
                }
                let mut closed = prior.clone();
                closed.exited = true;
                if closed != *issued || issued.owner_token != p.owner.token {
                    return Ok(false);
                }
                continue;
            }
            if issued.exited || issued.owner_token != p.owner.token {
                return Ok(false);
            }
            let identity = issued.window(&p.owner.query);
            let Some(raw) = self.get(task_window_root_key(self.g, &identity))? else {
                return Ok(false);
            };
            let (cut, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
            prior(cut, self.before.index)?;
            if root.identity != identity
                || root.owner_fence.owner_id != p.owner.id
                || root.owner_fence.owner_incarnation != p.owner.incarnation
                || u64::try_from(root.owner_fence.fencing_token) != Ok(p.owner.token)
                || root.released
                || root.expiry <= self.at
                || root.state != TaskWindowState::Open
                || root.slots_reserved != 1
                || root.credits_used != 1
                || root.quota.slot_count != 1
                || root.roster.expected_slots != 1
                || root.roster.plan_roster_sha256 != issued.seal
                || root.roster.manifest.content_sha256 != issued.seal
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn prior_drained(
        &self,
        owner: &Owner,
        proof: &meta_protocol::shuffle::proof::Proof,
        original: Option<&AnchorState>,
    ) -> io::Result<bool> {
        use meta_protocol::task::window::{execution_roots_range, TaskWindowRoot};
        use meta_storage::{ScanStart, StateFamily};
        let (lo, hi) = execution_roots_range(self.g, &owner.query).map_err(err)?;
        let mut cursor = self
            .view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&lo), Some(&hi))
            .map_err(err)?;
        let mut count = 0;
        loop {
            let page = cursor.next_page(16, 128 * 1024).map_err(err)?;
            if page.records.is_empty() && page.has_more {
                return Ok(false);
            }
            for row in page.records {
                count += 1;
                if count > 128 {
                    return Ok(false);
                }
                let (cut, root) = TaskWindowRoot::decode(&row.value).map_err(err)?;
                prior(cut, self.before.index)?;
                let Ok(token) = u64::try_from(root.owner_fence.fencing_token) else {
                    return Ok(false);
                };
                if let Some(anchor) = original {
                    if root.owner_fence.require_anchor(anchor).is_err()
                        || root.roster.plan_roster_sha256 != root.roster.manifest.content_sha256
                        || root.roster.expected_slots != 1
                        || root.quota.slot_count != 1
                    {
                        return Ok(false);
                    }
                } else if token == owner.token {
                    continue;
                }
                if token > owner.token
                    || !root.released
                    || !proof.issuances.iter().any(|v| {
                        v.owner_token == token
                            && v.window(&owner.query) == root.identity
                            && v.seal == root.roster.plan_roster_sha256
                    })
                {
                    return Ok(false);
                }
            }
            if !page.has_more {
                break;
            }
        }
        Ok(original.is_none() || count == proof.issuances.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command::AnchorReceipt, execution::owner::CoordinatorWork, shuffle::proof::Issuance,
    };

    fn original() -> AnchorState {
        AnchorState {
            anchor: AnchorReceipt {
                execution_id: "ordinary-read".into(),
                owner_id: "coordinator-a".into(),
                owner_incarnation: "12345678-1234-4234-9234-123456789abc".into(),
                fencing_token: 7,
                acquired_at: InstantValue {
                    epoch_second: 1,
                    nano: 0,
                },
                expires_at: InstantValue {
                    epoch_second: 2,
                    nano: 0,
                },
            },
            version: 4,
            query_tenant: Some("tenant-a".into()),
            recovery_drain_state: 0,
            coordinator_work: None,
            quality_parent: None,
            publication_revision: Some(1),
            shuffle_sealed: false,
            retired: false,
        }
    }

    #[test]
    fn expired_read_cannot_resume_pending_work_or_a_previously_claimed_execution() {
        let mut before = original();
        let now = before.anchor.expires_at;
        assert!(!expired_original(&before, before.anchor.acquired_at));
        assert!(expired_original(&before, now));
        before.coordinator_work = Some(CoordinatorWork {
            token: before.anchor.fencing_token,
            domain_id: "12345678-1234-4234-9234-123456789aaa".into(),
            incarnation_id: before.anchor.owner_incarnation.clone(),
            exited: false,
        });
        assert!(!expired_original(&before, now));
        before.coordinator_work.as_mut().unwrap().exited = true;
        assert!(expired_original(&before, now));
        for blocked in [
            AnchorState {
                shuffle_sealed: true,
                ..original()
            },
            AnchorState {
                retired: true,
                ..original()
            },
            AnchorState {
                quality_parent: Some(("parent".into(), 5)),
                ..original()
            },
            AnchorState {
                query_tenant: None,
                publication_revision: None,
                ..original()
            },
            AnchorState {
                recovery_drain_state: 1,
                ..original()
            },
        ] {
            assert!(!expired_original(&blocked, now));
        }
    }

    #[test]
    fn checkpoint_requires_an_actual_issuance_from_the_exact_original_owner() {
        let anchor = original();
        let old = &anchor.anchor;
        let mut proof = Proof {
            owner: Owner {
                query: old.execution_id.clone(),
                id: old.owner_id.clone(),
                incarnation: old.owner_incarnation.clone(),
                token: 7,
            },
            event: [1; 16],
            admission: [2; 32],
            expected: 6,
            root: [3; 32],
            recoverable: true,
            issuances: vec![],
        };
        assert!(!original_checkpoint(&anchor, &proof));
        proof.issuances.push(Issuance {
            stage: 1,
            partition: 0,
            seal: [9; 32],
            owner_token: 7,
            exited: true,
        });
        assert!(original_checkpoint(&anchor, &proof));
        proof.recoverable = false;
        assert!(!original_checkpoint(&anchor, &proof));
        proof.recoverable = true;
        proof.issuances[0].owner_token = 6;
        assert!(!original_checkpoint(&anchor, &proof));
        proof.issuances[0].owner_token = 7;
        proof.owner.incarnation = "12345678-1234-4234-9234-123456789abd".into();
        assert!(!original_checkpoint(&anchor, &proof));
    }
}

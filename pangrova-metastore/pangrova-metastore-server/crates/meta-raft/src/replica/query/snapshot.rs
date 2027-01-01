//! Selected full-generation journal closure; exact pair, provider and future
//! reserve accounting in one pinned ReadView, no provider I/O.
use meta_protocol::{
    execution::owner::{self, ExecutionOwnerBudget, ExecutionTokenHighwater},
    journal::acceptance::{
        self as journal, CommittedJournalTransfer, JournalPairOccupancy, JournalRelativeRecord,
        JournalRelativeValue, JournalTransfer, QueryJournalIdempotency, QueryJournalRecord,
    },
    journal::command::{JournalEventSelector, QueryJournalIntent, QueryJournalReceipt},
    journal::provider::{self, QueryJournalProviderAuthority, QueryJournalProviderPolicy},
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, RouteState, ScopeRoute,
        EXECUTION_OWNER_SCOPE,
    },
    source::input::FrameTransferPhase,
    source::query::{self, OriginalQueryAdmission},
    state::{self, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_state_machine::source::require_journal_owner;
use meta_storage::{Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn prior(revision: u64, applied: PersistedLogId) -> io::Result<()> {
    if revision == 0 || revision > applied.index {
        return Err(err("journal row outside applied boundary"));
    }
    Ok(())
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QueryReservedReceipts {
    pub count: u64,
    pub bytes: u64,
    pub pending_exits: u64,
}
impl QueryReservedReceipts {
    fn add(&mut self, count: u64, bytes: u64) -> io::Result<()> {
        self.count = self
            .count
            .checked_add(count)
            .ok_or_else(|| err("query future receipt count overflow"))?;
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| err("query future receipt bytes overflow"))?;
        Ok(())
    }
}
pub struct QueryJournalSnapshot<'a, 'b> {
    view: &'a ReadView<'b>,
    g: u64,
    applied: PersistedLogId,
    budget: ExecutionOwnerBudget,
    receipt: ReceiptBudget,
    authority: QueryJournalProviderAuthority,
    authority_revision: u64,
    token: ExecutionTokenHighwater,
    qualified: bool,
    provider_seen: bool,
    primaries: u64,
    indexes: u64,
    pair_bytes: u64,
    reserved_growth: u64,
    reserved_receipts: QueryReservedReceipts,
    reference_records: usize,
    reference_bytes: usize,
    remaining_records: usize,
    remaining_bytes: usize,
}
impl<'a, 'b> QueryJournalSnapshot<'a, 'b> {
    pub fn load(
        view: &'a ReadView<'b>,
        g: u64,
        applied: PersistedLogId,
        crypto: &rustls::crypto::CryptoProvider,
        allow_partial_reopen: bool,
        reference_records: usize,
        reference_bytes: usize,
    ) -> io::Result<Option<Self>> {
        if g == 0 || applied.index == 0 || reference_records == 0 || reference_bytes == 0 {
            return Err(err("journal snapshot bounds"));
        }
        let budget_key = owner::budget_key(g).map_err(err)?;
        let policy_key = provider::query_journal_provider_key(g).map_err(err)?;
        let budget_raw = view.read(Family::State, &budget_key).map_err(err)?;
        let policy_raw = view.read(Family::State, &policy_key).map_err(err)?;
        let (Some(budget_raw), Some(policy_raw)) = (&budget_raw, &policy_raw) else {
            if budget_raw.is_some() || policy_raw.is_some() {
                return Err(err("journal budget/provider cardinality mismatch"));
            }
            return Ok(None);
        };
        let (br, budget) = ExecutionOwnerBudget::decode(budget_raw).map_err(err)?;
        prior(br, applied)?;
        let (authority_revision, authority) =
            QueryJournalProviderAuthority::decode(policy_raw).map_err(err)?;
        prior(authority_revision, applied)?;
        if budget.max_journal_event_bytes != authority.policy.maximum_event_bytes {
            return Err(err("journal selected policy bound mismatch"));
        }
        let receipt_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
        let receipt_raw = view
            .read(Family::State, &receipt_key)
            .map_err(err)?
            .ok_or_else(|| err("journal receipt budget absent"))?;
        let (rr, receipt) = ReceiptBudget::decode(&receipt_raw).map_err(err)?;
        prior(rr, applied)?;
        meta_protocol::root::scope::require_execution_receipt_policy(receipt).map_err(err)?;
        let token_raw = view
            .read(Family::State, &owner::token_key(g).map_err(err)?)
            .map_err(err)?
            .ok_or_else(|| err("global journal fencing token absent"))?;
        let (tr, token) = ExecutionTokenHighwater::decode(&token_raw).map_err(err)?;
        prior(tr, applied)?;
        let directory_raw = view
            .read(
                Family::State,
                &directory::scope_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?,
            )
            .map_err(err)?
            .ok_or_else(|| err("journal execution scope route absent"))?;
        let directory = ScopeRoute::decode(&directory_raw).map_err(err)?;
        prior(directory.directory_revision, applied)?;
        if directory.stable_scope_id != EXECUTION_OWNER_SCOPE || directory.transfer_id.is_some() {
            return Err(err("journal scope route mismatch"));
        }
        let qualified = if authority.evidence.is_some() {
            authority.verify_selected(crypto).map_err(err)?;
            true
        } else {
            false
        };
        match directory.state {
            RouteState::Active => {
                if !qualified {
                    return Err(err("active journal scope no signed provider"));
                }
                let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
                    g,
                    EXECUTION_OWNER_SCOPE,
                )
                .map_err(err)?;
                let raw = view
                    .read(Family::State, &key)
                    .map_err(err)?
                    .ok_or_else(|| err("journal scope recovery qualification absent"))?;
                meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&raw)
                    .map_err(err)?
                    .require_route(&directory, applied)
                    .map_err(err)?;
            }
            RouteState::Provisioning => {
                if !qualified && !allow_partial_reopen {
                    return Err(err("unqualified journal pending cannot enter capture"));
                }
                let key = meta_protocol::root::scope::scope_recovery_pending_key(g).map_err(err)?;
                let raw = view
                    .read(Family::State, &key)
                    .map_err(err)?
                    .ok_or_else(|| err("journal pending witness absent"))?;
                let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(
                    pending,
                ) = meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&raw)
                    .map_err(err)?
                else {
                    return Err(err("journal pending wrong kind"));
                };
                if pending.route != directory.binding().map_err(err)?
                    || !pending.created.at_or_before(applied)
                {
                    return Err(err("journal pending route mismatch"));
                }
                if budget.journal_records != 0
                    || budget.journal_bytes != 0
                    || budget.journal_reserved_bytes != 0
                    || receipt.reserved_count != 0
                    || receipt.reserved_bytes != 0
                {
                    return Err(err("pending journal scope cannot host work"));
                }
            }
            _ => return Err(err("journal scope not selected")),
        }
        Ok(Some(Self {
            view,
            g,
            applied,
            budget,
            receipt,
            authority,
            authority_revision,
            token,
            qualified,
            provider_seen: false,
            primaries: 0,
            indexes: 0,
            pair_bytes: 0,
            reserved_growth: 0,
            reserved_receipts: QueryReservedReceipts::default(),
            reference_records,
            reference_bytes,
            remaining_records: reference_records,
            remaining_bytes: reference_bytes,
        }))
    }
    fn need(&mut self, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
        self.reference(family, key)?
            .ok_or_else(|| err("journal original reference absent"))
    }
    fn reference(&mut self, family: Family, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.remaining_records = self
            .remaining_records
            .checked_sub(1)
            .ok_or_else(|| err("journal reference count exhausted"))?;
        let raw = self.view.read(family, key).map_err(err)?;
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(key.len())
            .and_then(|v| v.checked_sub(raw.as_ref().map_or(0, Vec::len)))
            .ok_or_else(|| err("journal reference bytes exhausted"))?;
        Ok(raw)
    }
    fn original_actor(
        &mut self,
        cert: [u8; 32],
        initial_revision: u64,
        role: RootActorRole,
        logical: Option<(&str, &str)>,
        effect_revision: u64,
        cut: Option<PersistedLogId>,
    ) -> io::Result<()> {
        if initial_revision == 0 || initial_revision > effect_revision {
            return Err(err("journal historical actor revision outside record"));
        }
        let raw = self.need(
            Family::State,
            &directory::actor_enrollment_key(self.g, cert).map_err(err)?,
        )?;
        let (revision, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(revision, self.applied)?;
        let expected = RootActorProcess::for_actor(&actor).map_err(err)?;
        let raw = self.need(Family::State, &expected.key(self.g).map_err(err)?)?;
        let (pr, index) = RootActorProcess::decode(&raw).map_err(err)?;
        prior(pr, self.applied)?;
        if actor.role != role
            || actor.certificate_sha256 != cert
            || pr != initial_revision
            || expected != index
            || actor.active && revision != initial_revision
            || !actor.active && revision <= effect_revision
            || logical
                .is_some_and(|(id, inc)| actor.logical_id != id || actor.process_incarnation != inc)
        {
            return Err(err("journal historical actor/permanent process mismatch"));
        }
        if let Some(cut) = cut {
            if effect_revision != cut.index {
                return Err(err("journal phase actor cut mismatch"));
            }
            meta_protocol::object::transfer::require_historical_actor(
                cut,
                self.applied,
                initial_revision,
                role,
                cert,
                revision,
                &actor,
                pr,
                &index,
            )
            .map_err(err)?;
        }
        Ok(())
    }
    fn require_reference(
        policy: &QueryJournalProviderPolicy,
        query: &str,
        event: [u8; 16],
        reference: &ImmutableObjectRef,
    ) -> io::Result<()> {
        let target = ImmutableObjectTarget {
            provider: reference.provider,
            scope_sha256: reference.scope_sha256,
            object_key: reference.object_key.clone(),
            size_bytes: reference.size_bytes,
            content_sha256: reference.content_sha256,
        };
        policy
            .require_revision(query, event, &target, reference)
            .map_err(err)
    }
    fn require_transfer(
        &mut self,
        record: &QueryJournalRecord,
        terminal: bool,
        transfer: &JournalTransfer,
        target: &ImmutableObjectTarget,
        revision: u64,
    ) -> io::Result<()> {
        let policy = &self.authority.policy;
        let max = policy.maximum_event_bytes;
        if transfer
            .cuts
            .verified_cut()
            .or(transfer.cuts.ack_cut())
            .or(transfer.cuts.start_cut())
            .is_some_and(|cut| cut.index > revision)
        {
            return Err(err(
                "journal original transfer cut exceeds selected row revision",
            ));
        }
        let (event_id, draft_sha256) = record.selected_transfer(terminal, max).map_err(err)?;
        policy
            .require_target(record.query_id(), event_id, target)
            .map_err(err)?;
        if let Some(starter) = &transfer.starter {
            let selector = JournalEventSelector {
                query_id: record.query_id().to_owned(),
                event_id,
                draft_sha256,
            };
            let op = QueryJournalIntent::Start {
                selector,
                actor: starter.clone(),
                terminal,
            }
            .operation_id()
            .map_err(err)?;
            let deadline = transfer
                .started_deadline
                .ok_or_else(|| err("journal START deadline absent"))?;
            let start = JournalTransfer::start_commitment(
                draft_sha256,
                &op,
                starter,
                target,
                deadline,
                max,
            )
            .map_err(err)?;
            match &transfer.phase {
                FrameTransferPhase::Started { start_sha256 } if *start_sha256 == start => (),
                FrameTransferPhase::Acknowledged {
                    start_sha256,
                    revision,
                }
                | FrameTransferPhase::Verified {
                    start_sha256,
                    revision,
                } if *start_sha256 == start => policy
                    .require_revision(record.query_id(), event_id, target, revision)
                    .map_err(err)?,
                _ => return Err(err("journal START commitment mismatch")),
            }
            transfer.cuts.require_at(self.applied).map_err(err)?;
            let start = transfer
                .cuts
                .start_cut()
                .ok_or_else(|| err("journal original START cut absent"))?;
            self.original_actor(
                starter.certificate_sha256,
                starter.enrollment_revision,
                RootActorRole::QueryJournalProvider,
                None,
                start.index,
                Some(start),
            )?;
            if let Some(ack) = transfer.cuts.ack_cut() {
                self.original_actor(
                    starter.certificate_sha256,
                    starter.enrollment_revision,
                    RootActorRole::QueryJournalProvider,
                    None,
                    ack.index,
                    Some(ack),
                )?;
            }
            if let Some(verify) = transfer.cuts.verified_cut() {
                let actor = transfer
                    .verified_actor
                    .as_ref()
                    .ok_or_else(|| err("journal original VERIFY actor absent"))?;
                self.original_actor(
                    actor.certificate_sha256,
                    actor.enrollment_revision,
                    RootActorRole::QueryJournalProvider,
                    None,
                    verify.index,
                    Some(verify),
                )?;
            }
        } else if transfer.phase != FrameTransferPhase::Reserved
            || transfer.started_deadline.is_some()
        {
            return Err(err("journal phase without starter"));
        }
        Ok(())
    }
    fn require_committed(&mut self, proof: &CommittedJournalTransfer) -> io::Result<()> {
        proof.require_at(self.applied).map_err(err)?;
        let start = proof
            .cuts
            .start_cut()
            .ok_or_else(|| err("journal committed START cut absent"))?;
        let ack = proof
            .cuts
            .ack_cut()
            .ok_or_else(|| err("journal committed ACK cut absent"))?;
        let verify = proof
            .cuts
            .verified_cut()
            .ok_or_else(|| err("journal committed VERIFY cut absent"))?;
        self.original_actor(
            proof.starter.certificate_sha256,
            proof.starter.enrollment_revision,
            RootActorRole::QueryJournalProvider,
            None,
            start.index,
            Some(start),
        )?;
        self.original_actor(
            proof.starter.certificate_sha256,
            proof.starter.enrollment_revision,
            RootActorRole::QueryJournalProvider,
            None,
            ack.index,
            Some(ack),
        )?;
        self.original_actor(
            proof.verifier.certificate_sha256,
            proof.verifier.enrollment_revision,
            RootActorRole::QueryJournalProvider,
            None,
            verify.index,
            Some(verify),
        )?;
        Ok(())
    }
    fn require_original(&mut self, record: &QueryJournalRecord, revision: u64) -> io::Result<()> {
        let (owner, subject, reserved) = match record {
            QueryJournalRecord::Pending(v) | QueryJournalRecord::Closed { original: v, .. } => {
                (&v.draft.owner, &v.draft.subject, v.transfer.reserved_at)
            }
            QueryJournalRecord::Accepted {
                value,
                accepted_transfer,
                ..
            } => (
                &value.original_owner,
                &value.subject,
                accepted_transfer.reserved_at,
            ),
        };
        self.token.require_issued(owner.fence).map_err(err)?;
        let key = state::authoritative_anchor_key(self.g, record.query_id()).map_err(err)?;
        let (anchor_revision, anchor) =
            state::AnchorState::decode(&self.need(Family::State, &key)?).map_err(err)?;
        prior(anchor_revision, self.applied)?;
        let resumed = record.shuffle_successor().is_some()
            || (!record.permits_retirement() && anchor.anchor.fencing_token > owner.fence);
        if resumed {
            let view = self.view;
            if !meta_state_machine::require_shuffle_journal(
                view,
                self.g,
                self.applied,
                &anchor,
                record,
                None,
                |key| self.reference(Family::State, &key),
            )? {
                return Err(err("journal replacement lacks original Shuffle evidence"));
            }
            if let Some(successor) = record.shuffle_successor() {
                self.token.require_issued(successor.fence).map_err(err)?;
            }
        }
        require_journal_owner(
            owner,
            &anchor.anchor,
            anchor.coordinator_work.as_ref(),
            record.permits_retirement() || resumed,
        )?;
        if anchor.query_tenant.as_deref() != Some(subject.tenant.as_str())
            || (anchor.retired && !record.permits_retirement())
        {
            return Err(err("journal and tenant execution grant disagree"));
        }
        // Reserve can only follow the exact accepted record. A terminal
        // publication can coexist with pending physical work until Exit.
        if anchor.coordinator_work.is_some() {
            let QueryJournalRecord::Accepted {
                accepted_transfer, ..
            } = record
            else {
                return Err(err("Coordinator work precedes journal acceptance"));
            };
            if anchor_revision <= accepted_transfer.committed_at.index {
                return Err(err("Coordinator work differs from accepted journal grant"));
            }
        }
        if anchor.coordinator_work_pending() {
            let slot = owner::CoordinatorWork::exit_receipt_bytes(&anchor, self.receipt)
                .map_err(err)?
                .ok_or_else(|| err("pending Coordinator exit exceeds receipt policy"))?;
            self.reserved_receipts.add(1, slot)?;
            self.reserved_receipts.pending_exits = self
                .reserved_receipts
                .pending_exits
                .checked_add(1)
                .ok_or_else(|| err("query pending exit count overflow"))?;
        }
        let key = query::admission_key(self.g, record.query_id().as_bytes()).map_err(err)?;
        let (ar, original) =
            OriginalQueryAdmission::decode(&self.need(Family::State, &key)?).map_err(err)?;
        prior(ar, self.applied)?;
        if ar >= reserved.index
            || owner.coordinator_enrollment_revision >= reserved.index
            || !reserved.at_or_before(self.applied)
            || ar > revision
        {
            return Err(err("journal historical original query admission mismatch"));
        }
        record.require_original_admission(&original).map_err(err)?;
        if let QueryJournalRecord::Closed { proof, .. } = record {
            if anchor_revision <= revision
                && (proof.anchor_expiry != anchor.anchor.expires_at || anchor.retired)
            {
                return Err(err("closed quality expiry differs from original anchor"));
            }
            if proof.observed_at < original.admitted_at || anchor.coordinator_work.is_some() {
                return Err(err("closed quality must have no execution work"));
            }
        }
        let owner_at = |s: &mut Self,
                        owner: &meta_protocol::source::publication::DdlExecutionOwner,
                        cut: Option<PersistedLogId>,
                        revision: u64| {
            s.original_actor(
                owner.coordinator_certificate_sha256,
                owner.coordinator_enrollment_revision,
                RootActorRole::Coordinator,
                Some((&owner.owner_id, &owner.owner_incarnation)),
                cut.map_or(revision, |v| v.index),
                cut,
            )
        };
        // ACK preserves original provider custody and does not imply a live
        // foreground Coordinator. Use actual last live START or VERIFY cut.
        let live_cut = |t: &JournalTransfer| t.cuts.verified_cut().or(t.cuts.start_cut());
        // The original foreground owner was enrolled before START, not only
        // before the later VERIFY or COMMIT. ACK alone never grants live ownership.
        let owner_transfer = |s: &mut Self,
                              owner: &meta_protocol::source::publication::DdlExecutionOwner,
                              t: &JournalTransfer,
                              revision: u64|
         -> io::Result<()> {
            if t.cuts
                .start_cut()
                .is_some_and(|start| owner.coordinator_enrollment_revision > start.index)
            {
                return Err(err("journal original owner enrolled after START"));
            }
            owner_at(s, owner, live_cut(t), revision)
        };
        let owner_committed = |s: &mut Self,
                               owner: &meta_protocol::source::publication::DdlExecutionOwner,
                               p: &CommittedJournalTransfer,
                               revision: u64|
         -> io::Result<()> {
            let start = p
                .cuts
                .start_cut()
                .ok_or_else(|| err("journal original owner START absent"))?;
            if owner.coordinator_enrollment_revision > start.index {
                return Err(err("journal original owner enrolled after START"));
            }
            // Exact cuts are strictly ordered. Same permanent original actor and
            // later revocation bound at COMMIT prove it remained valid at VERIFY.
            owner_at(s, owner, Some(p.committed_at), revision)
        };
        match record {
            QueryJournalRecord::Pending(v) | QueryJournalRecord::Closed { original: v, .. } => {
                owner_transfer(self, owner, &v.transfer, revision)?;
                self.require_transfer(record, false, &v.transfer, &v.draft.target, revision)?;
            }
            QueryJournalRecord::Accepted {
                value,
                accepted_transfer,
                terminal_proof,
                terminal_transfer,
                write_commit,
                custody,
            } => {
                for frame in custody.frames() {
                    if let Some((reference, proof)) = frame.committed().map_err(err)? {
                        owner_committed(self, owner, &proof, revision)?;
                        self.require_committed(&proof)?;
                        Self::require_reference(
                            &self.authority.policy,
                            record.query_id(),
                            frame.draft.event_id,
                            &reference,
                        )?;
                    } else {
                        owner_transfer(self, owner, &frame.transfer, revision)?;
                        self.require_transfer(
                            record,
                            false,
                            &frame.transfer,
                            &frame.draft.target,
                            revision,
                        )?;
                    }
                }
                if let Some(link) = write_commit {
                    let scope = directory::SECURITY_SOURCE_PUBLICATION_SCOPE;
                    let key = state::receipt_budget_key(self.g, scope).map_err(err)?;
                    let (rev, budget) =
                        ReceiptBudget::decode(&self.need(Family::State, &key)?).map_err(err)?;
                    prior(rev, self.applied)?;
                    let key = state::receipt_key(self.g, scope, link.operation()).map_err(err)?;
                    let receipt =
                        meta_protocol::source::publication::SourceAuthorityReceipt::decode(
                            &self.need(Family::Auxiliary, &key)?,
                            budget.max_receipt_payload as usize,
                        )
                        .map_err(err)?;
                    link.require_receipt(&receipt).map_err(err)?;
                    if let Some(original) = link.paimon_publication() {
                        use meta_protocol::source::publication::SourceCell;
                        let key = original.key(self.g).map_err(err)?;
                        let raw = self.need(Family::State, &key)?;
                        let (revision, SourceCell::PaimonPublication(row)) =
                            SourceCell::decode(&raw).map_err(err)?
                        else {
                            return Err(err("missing original Paimon publication"));
                        };
                        if link.committed_at.index != revision || &row.original != original {
                            return Err(err("wrong Paimon publication or commit index"));
                        }
                    }
                    if let Some(work) = link.generated_work().map_err(err)? {
                        use meta_protocol::source::publication::SourceCell;
                        let key = work.key(self.g).map_err(err)?;
                        let raw = self.need(Family::State, &key)?;
                        if SourceCell::decode(&raw).map_err(err)?
                            != (
                                link.committed_at.index,
                                SourceCell::GeneratedWork(Box::new(work)),
                            )
                        {
                            return Err(err("missing original generated work index"));
                        }
                    }
                }
                owner_committed(self, owner, accepted_transfer, revision)?;
                self.require_committed(accepted_transfer)?;
                Self::require_reference(
                    &self.authority.policy,
                    record.query_id(),
                    value.accepted.event_id,
                    &value.accepted.frame,
                )?;
                if let Some(t) = &value.terminal {
                    let proof = terminal_proof
                        .as_ref()
                        .ok_or_else(|| err("journal terminal original transfer proof absent"))?;
                    let signer = t.successor.as_ref().unwrap_or(owner);
                    if signer.coordinator_enrollment_revision >= proof.reserved_at.index {
                        return Err(err("terminal owner enrolled after reserve"));
                    }
                    owner_committed(self, signer, proof, revision)?;
                    self.require_committed(proof)?;
                    Self::require_reference(
                        &self.authority.policy,
                        record.query_id(),
                        t.event_id,
                        &t.frame,
                    )?;
                }
                if let Some(t) = terminal_transfer {
                    if t.draft.owner.coordinator_enrollment_revision >= t.transfer.reserved_at.index
                    {
                        return Err(err("terminal owner enrolled after reserve"));
                    }
                    owner_transfer(self, &t.draft.owner, &t.transfer, revision)?;
                    self.require_transfer(record, true, &t.transfer, &t.draft.target, revision)?
                }
            }
        }
        Ok(())
    }
    pub fn observe(&mut self, record: &JournalRelativeRecord) -> io::Result<()> {
        prior(record.revision, self.applied)?;
        self.remaining_records = self.reference_records;
        self.remaining_bytes = self.reference_bytes;
        let max = self.authority.policy.maximum_event_bytes;
        match &record.value {
            JournalRelativeValue::Provider(v) => {
                if self.provider_seen
                    || v != &self.authority
                    || record.revision != self.authority_revision
                {
                    return Err(err("journal provider scan mismatch"));
                }
                self.provider_seen = true;
            }
            JournalRelativeValue::Primary(v) => {
                if !self.qualified {
                    return Err(err("journal record without signed provider"));
                }
                let expected = QueryJournalIdempotency::for_record(v, max).map_err(err)?;
                let key = journal::query_idempotency_key(
                    self.g,
                    &expected.principal,
                    expected.idempotency_key_sha256,
                )
                .map_err(err)?;
                let (ir, i) = QueryJournalIdempotency::decode(&self.need(Family::Auxiliary, &key)?)
                    .map_err(err)?;
                if ir != record.revision || i != expected {
                    return Err(err("journal primary/index revision mismatch"));
                }
                self.require_original(v, record.revision)?;
                let charge =
                    JournalPairOccupancy::for_record(self.g, v, record.revision, &i, ir, max)
                        .map_err(err)?;
                self.primaries = self
                    .primaries
                    .checked_add(1)
                    .ok_or_else(|| err("journal primary count overflow"))?;
                self.pair_bytes = self
                    .pair_bytes
                    .checked_add(charge.bytes())
                    .ok_or_else(|| err("journal bytes overflow"))?;
                self.reserved_growth = self
                    .reserved_growth
                    .checked_add(charge.reserved())
                    .ok_or_else(|| err("journal future growth overflow"))?;
                let (count, bytes) = QueryJournalReceipt::future_receipt_reserve(
                    v,
                    self.receipt.max_receipt_payload as usize,
                )
                .map_err(err)?;
                self.reserved_receipts.add(count, bytes)?;
                if self.primaries > self.budget.max_journal_records / 2
                    || self.pair_bytes > self.budget.max_journal_bytes
                    || self.reserved_growth > self.budget.max_journal_bytes
                {
                    return Err(err("journal scope capacity exceeded"));
                }
            }
            JournalRelativeValue::Idempotency(i) => {
                let key = journal::query_acceptance_key(self.g, &i.query_id).map_err(err)?;
                let (pr, p) = QueryJournalRecord::decode(&self.need(Family::State, &key)?, max)
                    .map_err(err)?;
                if pr != record.revision
                    || p.query_id() != i.query_id
                    || QueryJournalIdempotency::for_record(&p, max).map_err(err)? != *i
                {
                    return Err(err("journal reverse index mismatch"));
                }
                self.indexes = self
                    .indexes
                    .checked_add(1)
                    .ok_or_else(|| err("journal index count overflow"))?;
            }
        }
        Ok(())
    }
    /// The selected journal and pending execution exits share one receipt budget.
    /// The scanner verifies the exact aggregate against each scope's ledger.
    pub fn finish(self) -> io::Result<QueryReservedReceipts> {
        if !self.provider_seen
            || self.primaries != self.indexes
            || self.primaries.checked_add(self.indexes) != Some(self.budget.journal_records)
            || self.pair_bytes != self.budget.journal_bytes
            || self.reserved_growth != self.budget.journal_reserved_bytes
            || self.reserved_receipts.count > self.receipt.reserved_count
            || self.reserved_receipts.bytes > self.receipt.reserved_bytes
        {
            return Err(err(
                "journal selected occupancy/receipt reserve closure mismatch",
            ));
        }
        Ok(self.reserved_receipts)
    }
}

#[cfg(test)]
mod tests;

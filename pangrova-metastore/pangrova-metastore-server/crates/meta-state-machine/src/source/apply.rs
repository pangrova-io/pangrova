//! Route an authenticated command to one deterministic domain planner.
//! Each planner chooses the admission point only after its current authority
//! checks. A replay can return the original receipt, never another state delta.
use super::*;
use crate::CommittedCapacity;
use meta_protocol::storage::PersistedLogId;

mod catalog_mutation;
pub(super) mod cdc;
pub(super) mod checkpoint;
pub(super) mod embedding;
pub(super) mod event_slot;
mod external;
mod file_registry;
pub(super) mod indexing;
mod lineage;
mod managed;
pub(super) mod materialization;
pub(super) mod paimon;
pub(super) mod privilege;
mod quality;
mod quality_result;
pub(super) mod refresh;
mod security_audit;
pub(super) mod seed;
mod semantic;
mod session;
pub(super) mod stage_import;
mod stream;
mod stream_commit;
mod task;
pub(super) mod tenant;
mod write;

pub(super) enum PlanError {
    Denied,
    Rejected(SourceAuthorityRejection),
    Unavailable,
    Storage(io::Error),
}
impl From<io::Error> for PlanError {
    fn from(error: io::Error) -> Self {
        Self::Storage(error)
    }
}

pub(super) struct Transition<'a> {
    pub(super) cmd: &'a SourceAuthorityCommand,
    pub(super) applied: PersistedLogId,
    pub(super) scope_policy: &'a SourceScopePolicy,
    pub(super) config: &'a ConfigQualification,
    pub(super) provider: &'a rustls::crypto::CryptoProvider,
    pub(super) batch: &'a mut AtomicBatch,
    pub(super) snapshot_limits: CommittedCapacity,
    pub(super) format_domain: SourceDomainBudget,
    pub(super) native_reserve: Option<(u64, u64)>,
    pub(super) catalog_watch: Option<(String, String, u64, [u8; 32])>,
    pub(super) write_commit: Option<journal::write::WriteCommitPlan>,
    pub(super) proven_new: Option<bool>,
}

impl Transition<'_> {
    fn admit(
        &mut self,
        selected: &Selected<'_, '_>,
    ) -> Result<Option<SourceAuthorityReceipt>, PlanError> {
        if selected.exhausted {
            return Err(PlanError::Denied);
        }
        if self.proven_new.is_some() {
            return Err(err("source authority admission attempted twice").into());
        }
        let replay = match gate(
            selected.view,
            selected.generation,
            selected.previous,
            self.cmd,
            self.batch,
        )? {
            AdmissionDecision::Conflict => {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
            }
            AdmissionDecision::NotAdmittedUnavailable => return Err(PlanError::Unavailable),
            AdmissionDecision::ProvenNewOperation => None,
            AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(receipt)) => {
                Some(receipt)
            }
            AdmissionDecision::ExactReplay(_) => {
                return Err(err("source authority exact replay changed receipt kind").into());
            }
        };
        if replay.is_none()
            && !crate::recovery::horizon::source_custody_completion(&self.cmd.intent)
            && !crate::recovery::horizon::require_current(
                selected.view,
                selected.generation,
                selected.applied,
                &self.cmd.route,
                self.cmd.observed_at,
                self.snapshot_limits.membership,
                self.batch,
            )?
        {
            return Err(PlanError::Unavailable);
        }
        self.proven_new = Some(replay.is_none());
        Ok(replay)
    }

    fn transfer_receipt_budget(selected: &mut Selected<'_, '_>) -> Result<(), PlanError> {
        // live_freeze reads the shared source receipt budget to decode the old
        // freeze receipt. The common gate (replay/conflict) or source writer
        // (new mutation) owns the single comparison of that same pinned key.
        // Keep the original freeze receipt and every other authority preimage.
        let budget =
            state::receipt_budget_key(selected.generation, SECURITY_SOURCE_PUBLICATION_SCOPE)
                .map_err(err)?;
        selected.raw.remove(&(Family::State, budget));
        Ok(())
    }

    fn admit_ddl(
        &mut self,
        selected: &mut Selected<'_, '_>,
    ) -> Result<Option<Mutation>, PlanError> {
        let cmd = self.cmd;
        Self::transfer_receipt_budget(selected)?;
        if let Some(receipt) = self.admit(selected)? {
            if cmd.intent.require_outcome(&receipt.outcome).is_err() {
                return Err(PlanError::Denied);
            }
            return Ok(Some(Mutation {
                changes: Vec::new(),
                receipt,
                entered_now: false,
            }));
        }
        Ok(None)
    }

    pub(super) fn plan(&mut self, selected: &mut Selected<'_, '_>) -> Result<Mutation, PlanError> {
        match &self.cmd.intent {
            SourceIntent::Accept(i) => self.accept(selected, i),
            SourceIntent::Prepare(i) => self.prepare(selected, i),
            SourceIntent::Stage(i) => self.stage(selected, i),
            SourceIntent::FileSpace(_)
            | SourceIntent::StorageProfile(_)
            | SourceIntent::DeclareSnapshot(_) => self.file_space(selected),
            SourceIntent::Task(i) => self.task(selected, i),
            SourceIntent::TaskFrame(i) => self.task_frame(selected, i),
            SourceIntent::RevokeInsertRestrict(i) => self.revoke_insert_restrict(selected, i),
            SourceIntent::AttestSubject(subject) => self.attest_subject(selected, subject),
            SourceIntent::SqlSession(i) => self.sql_session(selected, i),
            SourceIntent::FreezeQuery(i) => self.freeze_query(selected, i),
            SourceIntent::QualityAudit(i) => self.quality_audit(selected, i),
            SourceIntent::SecurityAudit(i) => self.security_audit(selected, i),
            SourceIntent::LineageDelivery(i) => self.lineage_delivery(selected, i),
            SourceIntent::QualityResult(i) => self.quality_result(selected, i),
            SourceIntent::Index(i) => self.index_mutation(selected, i),
            SourceIntent::Embedding(i) => self.embedding(selected, i),
            SourceIntent::EventSlot(i) => self.event_slot(selected, i),
            SourceIntent::StreamCheckpoint(i) => self.freeze_checkpoint(selected, i),
            SourceIntent::MaterializationSeed(i) => self.materialization_seed(selected, i),
            SourceIntent::MaterializationRefresh(i) => self.freeze_refresh(selected, i),
            SourceIntent::Materialization(i) => self.materialization_mutation(selected, i),
            SourceIntent::Stream(i) => self.stream_mutation(selected, i),
            SourceIntent::StageImport(i) => self.stage_import(selected, i),
            SourceIntent::Cdc(i) => self.cdc(selected, i),
            SourceIntent::Privilege(i) => self.privilege(selected, i),
            SourceIntent::PaimonAddColumn(i) => self.paimon_add_column(selected, i),
            SourceIntent::PaimonCreate(i) => self.paimon_create(selected, i),
            SourceIntent::TenantMembership(i) => self.tenant_membership(selected, i),
            SourceIntent::External(i) => self.external_registration(selected, i),
            SourceIntent::Quality(i) => self.quality_mutation(selected, i),
            SourceIntent::Semantic(i) => self.semantic_mutation(selected, i),
            SourceIntent::ManagedIcebergCatalog(i) => self.managed_iceberg_catalog(selected, i),
            SourceIntent::ManagedFormat(_)
            | SourceIntent::QualifyCatalogConfig(_)
            | SourceIntent::QualifyNativeProofPolicy(_) => {
                Err(PlanError::Rejected(SourceAuthorityRejection::Unsupported))
            }
            SourceIntent::Qualify(i) => self.qualify(selected, i),
            SourceIntent::Catalog(i) => self.catalog(selected, i),
        }
    }
}

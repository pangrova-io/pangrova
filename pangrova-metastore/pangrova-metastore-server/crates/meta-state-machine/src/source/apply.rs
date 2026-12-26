//! Route an authenticated command to one deterministic domain planner.
//! Each planner chooses the admission point only after its current authority
//! checks. A replay can return the original receipt, never another state delta.
use super::*;
use meta_protocol::{snapshot::SnapshotLimits, storage::PersistedLogId};

mod catalog_mutation;
mod managed;
mod file_registry;
mod session;
mod task;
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
    pub(super) snapshot_limits: SnapshotLimits,
    pub(super) format_domain: SourceDomainBudget,
    pub(super) native_reserve: Option<(u64, u64)>,
    pub(super) catalog_watch: Option<(String, String, u64, [u8; 32])>,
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

    pub(super) fn plan(&mut self, selected: &mut Selected<'_, '_>) -> Result<Mutation, PlanError> {
        match &self.cmd.intent {
            SourceIntent::Accept(i) => self.accept(selected, i),
            SourceIntent::Prepare(i) => self.prepare(selected, i),
            SourceIntent::Stage(i) => self.stage(selected, i),
            SourceIntent::FileSpace(_) | SourceIntent::StorageProfile(_) => {
                self.file_space(selected)
            }
            SourceIntent::Task(i) => self.task(selected, i),
            SourceIntent::TaskFrame(i) => self.task_frame(selected, i),
            SourceIntent::RevokeInsertRestrict(i) => self.revoke_insert_restrict(selected, i),
            SourceIntent::AttestSubject(subject) => self.attest_subject(selected, subject),
            SourceIntent::SqlSession(i) => self.sql_session(selected, i),
            SourceIntent::FreezeQuery(i) => self.freeze_query(selected, i),
            SourceIntent::ManagedIcebergCatalog(i) => self.managed_iceberg_catalog(selected, i),
            SourceIntent::ManagedFormat(i) => self.managed_format(selected, i),
            SourceIntent::QualifyCatalogConfig(_) => Err(PlanError::Denied),
            SourceIntent::QualifyNativeProofPolicy(i) => {
                let _signature_only = proof_policy::verify_signature_cut(
                    selected,
                    i,
                    &self.cmd.route,
                    self.cmd.observed_at,
                    self.provider,
                )?;
                Err(PlanError::Denied)
            }
            SourceIntent::Qualify(i) => self.qualify(selected, i),
            SourceIntent::Catalog(i) => self.catalog(selected, i),
        }
    }
}

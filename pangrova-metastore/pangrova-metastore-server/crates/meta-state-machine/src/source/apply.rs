//! Route an authenticated command to one deterministic domain planner.
//! Each planner chooses the admission point only after its current authority
//! checks. A replay can return the original receipt, never another state delta.
use super::*;
use crate::CommittedCapacity;
use meta_protocol::storage::PersistedLogId;

mod catalog_mutation;
pub(super) mod cdc;
pub(super) mod checkpoint;
pub(super) mod compaction;
pub(super) mod generation;
mod maintenance;
pub(super) mod ai_model;
pub(super) mod embedding;
pub(super) mod event_dispatch;
mod event_merge;
pub(super) mod event_publication;
pub(super) mod event_posting;
pub(super) mod event_slot;
mod external;
mod external_window;
mod file_registry;
pub(super) mod generated;
pub(super) mod iceberg_seed;
pub(super) mod iceberg_append;
pub(super) mod ordinary_native;
pub(super) mod native_slot;
pub(super) mod native_origin;
pub(super) mod index_publication;
pub(super) mod index_build;
pub(super) mod index_retirement;
pub(super) mod index_text_commit;
mod index_rebuild;
pub(super) mod indexing;
pub(super) mod lance_ordinary_slot;
pub(super) mod lance_declaration;
pub(super) mod lance_namespace;
pub(super) mod training;
pub(super) mod feature;
mod lineage;
mod managed;
pub(super) mod materialization;
pub(super) mod materialization_reader;
pub(in crate::source) mod materialization_gc;
pub(in crate::source) mod interval_preparation;
pub(in crate::source) mod mode_change;
pub(super) mod materialization_schedule_retirement;
pub(super) mod retained;
pub(super) mod dependency;
pub(super) mod dependency_seed;
pub(super) mod lance_protected;
pub(in crate::source) mod protected_lance_task;
pub(super) mod paimon_reader;
pub(super) mod paimon_quality_reader;
pub(in crate::source) mod lance_quality_reader;
pub(in crate::source) mod lance_blob_reader;
pub(in crate::source) mod lance_official_btree;
pub(in crate::source) mod lance_read_control;
pub(in crate::source) mod dataset_flight;
pub(super) mod paimon;
pub(super) mod paimon_publication;
pub(in crate::source) mod paimon_mutation;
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
            SourceIntent::IndexPublication(i) => self.index_publication(selected, i),
            SourceIntent::IndexBuild(i) => self.index_build(selected, i),
            SourceIntent::Generation(i) => self.generation(selected, i),
            SourceIntent::CompactionPage(i) => self.compaction(selected, i),
            SourceIntent::PaimonPublication(i) => self.paimon_publication(selected, i),
            SourceIntent::TableMaintenance(i) => self.maintenance(selected, i),
            SourceIntent::LineageDelivery(i) => self.lineage_delivery(selected, i),
            SourceIntent::QualityResult(i) => self.quality_result(selected, i),
            SourceIntent::Index(i) => self.index_mutation(selected, i),
            SourceIntent::Embedding(i) => self.embedding(selected, i),
            SourceIntent::AiModel(i) => self.ai_model(selected, i),
            SourceIntent::EventPublication(i) => self.event_publication(selected, i),
            SourceIntent::EventSlot(i) => {
                let mutation = self.event_slot(selected,i)?;
                if self.proven_new != Some(false) {
                    if let Some(value) = i.commit() {
                        self.write_commit = Some(journal::write::plan_commit(
                            selected,&value.query.owner.execution_id,self.cmd,&mutation.receipt,self.applied,
                        )?.ok_or(PlanError::Denied)?);
                    }
                }
                Ok(mutation)
            }
            SourceIntent::LanceOrdinarySlot(i) => {
                let mutation = self.lance_ordinary_slot(selected, i)?;
                // An exact replay already owns both the original publication and journal cut.
                if self.proven_new == Some(false) {
                    return Ok(mutation);
                }
                if let Some(publication) = i.publication() {
                    let plan = journal::write::plan_commit(
                        selected, &publication.query.owner.execution_id,
                        self.cmd, &mutation.receipt, self.applied,
                    )?.ok_or(PlanError::Denied)?;
                    self.write_commit = Some(plan);
                }
                Ok(mutation)
            }
            SourceIntent::GeneratedPublication(i) => self.publish_generated(selected, i),
            SourceIntent::LanceDeclaration(i) => self.lance_declaration(selected, i),
            SourceIntent::LanceNamespace(i) => self.lance_namespace(selected, i),
            SourceIntent::TrainingDataset(i) => self.training_dataset(selected, i),
            SourceIntent::FeatureCatalog(i) => self.feature_catalog(selected, i),
            SourceIntent::StreamCheckpoint(i) => self.freeze_checkpoint(selected, i),
            SourceIntent::IcebergCreateSeed(i) => self.iceberg_create_seed(selected, i),
            SourceIntent::OrdinaryIcebergAppend(i) => self.ordinary_iceberg_append(selected, i),
            SourceIntent::MaterializationSeed(i) => self.materialization_seed(selected, i),
            SourceIntent::MaterializationRefresh(i) => self.freeze_refresh(selected, i),
            SourceIntent::LanceProtectedRead(i) => self.lance_protected(selected,i),
            SourceIntent::LanceBlobReader(i) => self.lance_blob_reader(selected,i),
            SourceIntent::LanceOfficialBtree(i) => self.lance_official_btree(selected, i),
            SourceIntent::LanceBlobReadControl(i) => self.lance_read_control(selected,i),
            SourceIntent::PaimonReader(i) => self.paimon_reader(selected, i),
            SourceIntent::PaimonQualityReader(i) => self.paimon_quality_reader(selected, i),
            SourceIntent::LanceQualityReader(i) => self.lance_quality_reader(selected, i),
            SourceIntent::MaterializationIntervalPreparation(i)=>self.materialization_interval_preparation(selected,i),
            SourceIntent::MaterializationModeChange(i)=>self.materialization_mode_change(selected,i),
            SourceIntent::MaterializationGc(i) => self.materialization_gc(selected,i),
            SourceIntent::MaterializationReader(i) => {
                let publication = selected.original_publication_revision(&i.owner)?;
                self.materialization_reader(selected, i, publication)
            },
            SourceIntent::Materialization(i) => self.materialization_mutation(selected, i),
            SourceIntent::Stream(i) => self.stream_mutation(selected, i),
            SourceIntent::StageImport(i) => self.stage_import(selected, i),
            SourceIntent::Cdc(i) => self.cdc(selected, i),
            SourceIntent::Privilege(i) => self.privilege(selected, i),
            SourceIntent::PaimonDropEmpty(i) => self.paimon_retire(
                selected, paimon::retirement::Retirement::Empty(i),
            ),
            SourceIntent::PaimonRename(i) => self.paimon_retire(
                selected, paimon::retirement::Retirement::Rename(i),
            ),
            SourceIntent::PaimonDropPublished(i) => self.paimon_retire(
                selected, paimon::retirement::Retirement::Published(i),
            ),
            SourceIntent::PaimonAddColumn(i) => self.paimon_add_column(selected, i),
            SourceIntent::PaimonCreate(i) => self.paimon_create(selected, i),
            SourceIntent::TenantMembership(i) => self.tenant_membership(selected, i),
            SourceIntent::External(i) => self.external_registration(selected, i),
            SourceIntent::Quality(i) => self.quality_mutation(selected, i),
            SourceIntent::Semantic(i) => self.semantic_mutation(selected, i),
            SourceIntent::ManagedIcebergCatalog(i) => self.managed_iceberg_catalog(selected, i),
            SourceIntent::QualifyNativeProofPolicy(i) if i.inspection_operation().is_ok_and(|v|v.is_some()) =>
                self.inspect_native_origin(selected,i),
            SourceIntent::QualifyNativeProofPolicy(i) if i.install_operation().is_ok_and(|v|v.is_some()) => {
                if matches!(i.action, meta_protocol::managed::origin::NativeProofPolicyInstallAction::Refresh { .. }) {
                    self.rotate_native_writer(selected, i)
                } else {
                    self.install_fresh_native(selected, i)
                }
            }
            SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::AdmitMaterialization(_))=>{
                let meta_protocol::managed::format::ManagedFormatAction::AdmitMaterialization(o)=&i.action else{return Err(PlanError::Denied);};
                self.admit_private_native(selected,i,o)
            }
            SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::Control(_)|meta_protocol::managed::format::ManagedFormatAction::BoundEffect{..})=>{
                self.native_slot_control(selected,i)
            }
            SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::AdmitOrdinary(_))=>{
                let meta_protocol::managed::format::ManagedFormatAction::AdmitOrdinary(o)=&i.action else{return Err(PlanError::Denied);};
                self.admit_ordinary_native(selected,i,o)
            }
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

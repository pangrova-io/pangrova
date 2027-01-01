//! Transport binding for SourceAuthority and QueryJournal. The body digest
//! checks the exact encoded payload for consistency. The outer
//! intent digest independently binds the domain's stable operation identity.
use super::{query_journal_mutation_request, source_authority_mutation_request, IntentEnvelope};
use crate::{
    journal::command::QueryJournalIntent, source::publication::SourceIntent, storage::CodecError,
};
use meta_common::digest::sha256;

const VERSION: u32 = 1;

impl IntentEnvelope {
    /// Bind canonical domain bytes, including the version and typed action.
    pub fn from_body(kind: u16, body: Vec<u8>) -> Self {
        Self {
            schema_version: Some(VERSION),
            kind: Some(u32::from(kind)),
            intent_sha256: Some(sha256(&body).to_vec()),
            canonical_original_body: body,
        }
    }

    fn checked_body(&self, expected: u16) -> Result<&[u8], CodecError> {
        if self.schema_version != Some(VERSION)
            || self.kind != Some(u32::from(expected))
            || self.intent_sha256.as_deref()
                != Some(sha256(&self.canonical_original_body).as_slice())
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(&self.canonical_original_body)
    }
}

impl TryFrom<source_authority_mutation_request::Action> for SourceIntent {
    type Error = CodecError;

    fn try_from(action: source_authority_mutation_request::Action) -> Result<Self, Self::Error> {
        use super::SourceIntentKind as Kind;
        use source_authority_mutation_request::Action;
        let (tag, envelope) = match action {
            Action::Accept(v) => (Kind::Accept, v),
            Action::Revoke(v) => (Kind::Revoke, v),
            Action::Subject(v) => (Kind::Subject, v),
            Action::Session(v) => (Kind::Session, v),
            Action::FreezeQuery(v) => (Kind::FreezeQuery, v),
            Action::Catalog(v) => (Kind::Catalog, v),
            Action::Prepare(v) => (Kind::Prepare, v),
            Action::Stage(v) => (Kind::Stage, v),
            Action::Task(v) => (Kind::Task, v),
            Action::Qualify(v) => (Kind::Qualify, v),
            Action::ManagedFormat(v) => (Kind::ManagedFormat, v),
            Action::FileSpace(v) => (Kind::FileSpace, v),
            Action::StorageProfile(v) => (Kind::StorageProfile, v),
            Action::External(v) => (Kind::External, v),
            Action::DeclareSnapshot(v) => (Kind::DeclareSnapshot, v),
            Action::ManagedIceberg(v) => (Kind::ManagedIceberg, v),
            Action::QualityResult(v) => (Kind::QualityResult, v),
            Action::QualityAudit(v) => (Kind::QualityAudit, v),
            Action::TenantMembership(v) => (Kind::TenantMembership, v),
            Action::SecurityAudit(v) => (Kind::SecurityAudit, v),
            Action::IndexPublication(v) => (Kind::IndexPublication, v),
            Action::IndexBuild(v) => (Kind::IndexBuild, v),
            Action::Generation(v) => (Kind::Generation, v),
            Action::CompactionPage(v) => (Kind::CompactionPage, v),
            Action::PaimonPublication(v) => (Kind::PaimonPublication, v),
            Action::TableMaintenance(v) => (Kind::TableMaintenance, v),
            Action::Index(v) => (Kind::Index, v),
            Action::Embedding(v) => (Kind::Embedding, v),
            Action::AiModel(v) => (Kind::AiModel, v),
            Action::EventPublication(v) => (Kind::EventPublication, v),
            Action::EventSlot(v) => (Kind::EventSlot, v),
            Action::LanceOrdinarySlot(v) => (Kind::LanceOrdinarySlot, v),
            Action::GeneratedPublication(v) => (Kind::GeneratedPublication, v),
            Action::LanceDeclaration(v) => (Kind::LanceDeclaration, v),
            Action::LanceNamespace(v) => (Kind::LanceNamespace, v),
            Action::TrainingDataset(v) => (Kind::TrainingDataset, v),
            Action::FeatureCatalog(v) => (Kind::FeatureCatalog, v),
            Action::StreamCheckpoint(v) => (Kind::StreamCheckpoint, v),
            Action::MaterializationSeed(v) => (Kind::MaterializationSeed, v),
            Action::MaterializationRefresh(v) => (Kind::MaterializationRefresh, v),
            Action::IcebergCreateSeed(v) => (Kind::IcebergCreateSeed, v),
            Action::OrdinaryIcebergAppend(v) => (Kind::OrdinaryIcebergAppend, v),
            Action::LanceProtectedRead(v) => (Kind::LanceProtectedRead,v),
            Action::LanceBlobReader(v) => (Kind::LanceBlobReader,v),
            Action::LanceOfficialBtree(v) => (Kind::LanceOfficialBtree, v),
            Action::LanceBlobReadControl(v) => (Kind::LanceBlobReadControl,v),
            Action::PaimonReader(v) => (Kind::PaimonReader, v),
            Action::PaimonQualityReader(v) => (Kind::PaimonQualityReader, v),
            Action::LanceQualityReader(v) => (Kind::LanceQualityReader, v),
            Action::MaterializationGc(v) => (Kind::MaterializationGc, v),
            Action::MaterializationReader(v) => (Kind::MaterializationReader, v),
            Action::MaterializationIntervalPreparation(v)=>(Kind::MaterializationIntervalPreparation,v),
            Action::MaterializationModeChange(v)=>(Kind::MaterializationModeChange,v),
            Action::Materialization(v) => (Kind::Materialization, v),
            Action::Stream(v) => (Kind::Stream, v),
            Action::StageImport(v) => (Kind::StageImport, v),
            Action::Cdc(v) => (Kind::Cdc, v),
            Action::PaimonDropEmpty(v) => (Kind::PaimonDropEmpty, v),
            Action::PaimonDropPublished(v) => (Kind::PaimonDropPublished, v),
            Action::PaimonRename(v) => (Kind::PaimonRename, v),
            Action::PaimonAddColumn(v) => (Kind::PaimonAddColumn, v),
            Action::PaimonCreate(v) => (Kind::PaimonCreate, v),
            Action::Privilege(v) => (Kind::Privilege, v),
            Action::LineageDelivery(v) => (Kind::LineageDelivery, v),
            Action::QualityRule(v) => (Kind::QualityRule, v),
            Action::Semantic(v) => (Kind::Semantic, v),
        };
        let tag = u16::try_from(tag as i32).map_err(|_| CodecError::Kind)?;
        Self::decode_body(tag, envelope.checked_body(tag)?)
    }
}

impl TryFrom<query_journal_mutation_request::Action> for QueryJournalIntent {
    type Error = CodecError;

    fn try_from(action: query_journal_mutation_request::Action) -> Result<Self, Self::Error> {
        use super::QueryJournalAction as Kind;
        use query_journal_mutation_request::Action;
        let (tag, envelope) = match action {
            Action::QualifyProvider(v) => (Kind::QualifyProvider, v),
            Action::Reserve(v) => (Kind::Reserve, v),
            Action::Start(v) => (Kind::Start, v),
            Action::Ack(v) => (Kind::Ack, v),
            Action::Verify(v) => (Kind::Verify, v),
            Action::Commit(v) => (Kind::Commit, v),
            Action::ReserveTerminal(v) => (Kind::ReserveTerminal, v),
            Action::StartTerminal(v) => (Kind::StartTerminal, v),
            Action::AckTerminal(v) => (Kind::AckTerminal, v),
            Action::VerifyTerminal(v) => (Kind::VerifyTerminal, v),
            Action::CommitTerminal(v) => (Kind::CommitTerminal, v),
            Action::ReserveWrite(v) => (Kind::ReserveWrite, v),
        };
        let tag = u16::try_from(tag as i32).map_err(|_| CodecError::Kind)?;
        let intent = Self::decode_body(envelope.checked_body(tag)?)?;
        if u16::from(intent.tag()) != tag {
            return Err(CodecError::Kind);
        }
        Ok(intent)
    }
}

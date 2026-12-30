// SPDX-License-Identifier: Apache-2.0
//! Join the guarded table publication to its original query. The source
//! receipt stays authoritative. No current head or task report can replace it.
use super::*;
use crate::{
    managed::iceberg::ManagedIcebergCatalogAction,
    source::quality::WriteQualityQuery,
    source::publication::{
        SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent, SourceIntentPreimage,
        SourceOutcome,
    },
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalWriteCommit {
    pub committed_at: PersistedLogId,
    original: SourceIntentPreimage,
}

/// Narrow proof for an authorized query-ID read. No object paths are exposed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedWriteCommit {
    pub committed_at: PersistedLogId,
    pub operation_id: Vec<u8>,
    pub intent_sha256: Hash,
    pub absolute_deadline: InstantValue,
    pub acceptance_sha256: Hash,
    pub commit_fingerprint: Hash,
    pub table_uuid: [u8; 16],
    pub expected_head_revision: u64,
    pub committed_head_revision: u64,
    pub source_kind: u16,
    pub namespace_revision: Option<u64>,
    pub metadata_location_sha256: Option<Hash>,
    pub publication_sha256: Option<Hash>,
    pub empty_append: bool,
}

impl JournalWriteCommit {
    pub(super) fn digest(&self) -> Result<Hash, CodecError> {
        self.original.digest()
    }
    fn selection(&self) -> Result<WriteQualityQuery, CodecError> {
        let query = match &self.original.intent {
            SourceIntent::ManagedIcebergCatalog(intent) => {
                let ManagedIcebergCatalogAction::CommitTable { permit: Some(permit), .. } = &intent.action else {
                    return Err(CodecError::Kind);
                };
                permit.selection(intent)?
            }
            SourceIntent::Accept(i) if i.genesis_sql.is_some() => i.genesis_query()?,
            SourceIntent::PaimonPublication(intent) if intent.commit().is_some() => intent.query.clone(),
            SourceIntent::EventSlot(intent) => intent.commit().ok_or(CodecError::Kind)?.query.clone(),
            SourceIntent::LanceOrdinarySlot(intent) => intent.publication().ok_or(CodecError::Kind)?.query.clone(),
            _ => return Err(CodecError::Kind),
        };
        query.statement_sha256()?;
        Ok(query)
    }

    pub(super) fn fingerprint(&self) -> Result<Hash, CodecError> {
        Ok(self.selection()?.commit_fingerprint)
    }

    /// Historical readback joins the *two exact versions* committed at this log
    /// index. A later table head, including an equivalent digest, is irrelevant.
    pub fn paimon_publication(&self) -> Option<&crate::source::paimon::publication::Intent> {
        let SourceIntent::PaimonPublication(intent) = &self.original.intent else { return None };
        intent.commit().map(|_|intent.as_ref())
    }

    pub fn lance_publication(&self) -> Option<&crate::source::ordinary::Publication> {
        let SourceIntent::LanceOrdinarySlot(intent) = &self.original.intent else { return None };
        intent.publication()
    }

    pub fn require_lance_pair(
        &self,
        record: &crate::source::ordinary::PublicationState,
    ) -> Result<(), CodecError> {
        use crate::source::ordinary::{Action, Finish};
        let SourceIntent::LanceOrdinarySlot(intent) = &self.original.intent else {
            return Err(CodecError::Kind);
        };
        let Action::Final(original, Finish::Publish(objects)) = &intent.action else {
            return Err(CodecError::Kind);
        };
        record.require_pair(original, objects)
    }

    pub fn generated_original(
        &self,
    ) -> Result<&crate::managed::iceberg::ManagedIcebergCatalogIntent, CodecError> {
        let SourceIntent::ManagedIcebergCatalog(intent) = &self.original.intent else {
            return Err(CodecError::Kind);
        };
        Ok(intent)
    }

    pub fn generated_work(
        &self,
    ) -> Result<Option<crate::managed::iceberg::GeneratedWork>, CodecError> {
        if !matches!(self.original.intent, SourceIntent::ManagedIcebergCatalog(_)) {
            self.selection()?;
            return Ok(None);
        }
        crate::managed::iceberg::GeneratedWork::for_intent(self.generated_original()?)
    }

    pub fn operation(&self) -> &[u8] {
        &self.original.operation_id
    }

    pub fn require_receipt(
        &self,
        receipt: &SourceAuthorityReceipt,
    ) -> Result<VerifiedWriteCommit, CodecError> {
        let query = self.selection()?;
        let intent = &self.original.intent;
        if receipt.operation_id != self.original.operation_id
            || receipt.intent_sha256 != self.original.digest()?
            || receipt.absolute_deadline != self.original.absolute_deadline
            || receipt.applied_revision != self.committed_at.index
        {
            return Err(CodecError::Inconsistent);
        }
        intent.require_outcome(&receipt.outcome)?;
        let (committed_head_revision, namespace_revision, metadata_location_sha256, publication_sha256) =
            match (intent, &receipt.outcome) {
                (SourceIntent::ManagedIcebergCatalog(_), SourceOutcome::ManagedIcebergCatalog(outcome)) => (
                    outcome.head_revision, Some(outcome.namespace_revision),
                    Some(Sha256::digest(outcome.metadata_location.as_bytes()).into()), None,
                ),
                (SourceIntent::Accept(i), SourceOutcome::Accepted {head_revision,version,manifest_sha256,..})
                        if i.genesis_sql.is_some() && *head_revision == 2 && *version == 1 => (
                    *head_revision,None,None,Some(*manifest_sha256),
                ),
                (SourceIntent::PaimonPublication(i), SourceOutcome::PaimonPublication(_)) => (
                    if i.empty() { query.expected_head_revision } else { receipt.applied_revision },
                    None, None, Some(i.publication_sha256().ok_or(CodecError::Kind)?),
                ),
                (SourceIntent::EventSlot(i), SourceOutcome::EventSlot(_)) if i.commit().is_some() => (
                    query.expected_head_revision, None, None, Some(i.template_sha256),
                ),
                (SourceIntent::LanceOrdinarySlot(i), SourceOutcome::LanceOrdinarySlot(_)) => (
                    query.expected_head_revision.checked_add(1).ok_or(CodecError::Bounds)?,
                    None, None, Some(i.publication().ok_or(CodecError::Kind)?.manifest_sha256),
                ),
                _ => return Err(CodecError::Kind),
            };
        Ok(VerifiedWriteCommit {
            committed_at: self.committed_at,
            operation_id: receipt.operation_id.clone(),
            intent_sha256: receipt.intent_sha256,
            absolute_deadline: receipt.absolute_deadline,
            acceptance_sha256: query.acceptance_sha256,
            commit_fingerprint: query.commit_fingerprint,
            table_uuid: query.scope.target.table_uuid,
            expected_head_revision: query.expected_head_revision,
            committed_head_revision,
            source_kind: intent.discriminator(),
            empty_append: matches!(intent, SourceIntent::PaimonPublication(i) if i.empty()),
            namespace_revision,
            metadata_location_sha256,
            publication_sha256,
        })
    }

    pub(super) fn append(
        &self,
        out: &mut Vec<u8>,
        accepted: &QueryJournalAcceptance,
        initial: PersistedLogId,
        terminal: Option<PersistedLogId>,
        revision: u64,
    ) -> Result<(), CodecError> {
        let query = self.selection()?;
        let at = self.committed_at;
        if accepted.assignment_statement_sha256.is_some()
            || accepted.original_owner != query.owner
            || accepted.accepted.acceptance_sha256 != query.acceptance_sha256
            || accepted.subject.tenant != query.scope.target.tenant
            || accepted.subject.principal != query.scope.principal
            || initial.index >= at.index
            || !initial.at_or_before(at)
            || terminal.is_some_and(|end| at.index >= end.index || !at.at_or_before(end))
            || at.index > revision
        {
            return Err(CodecError::Inconsistent);
        }
        at.append_payload(out);
        framed(out, &self.original.encode()?)?;
        if terminal.is_none() {
            // Retain space for the terminal draft owner, target and verified
            // revision (three object text fields), actors and fixed phase cuts.
            let mut owner = Vec::new();
            accepted.original_owner.append(&mut owner)?;
            let terminal_bound = owner.len() + 3 * crate::object::MAX_OBJECT_TEXT_BYTES + 1024;
            if out.len() + terminal_bound > MAX_ACCEPTANCE_RECORD_BYTES {
                return Err(CodecError::Bounds);
            }
        }
        Ok(())
    }

    pub(super) fn read(cursor: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            committed_at: PersistedLogId::read_payload(cursor)?,
            original: SourceIntentPreimage::decode(&read_frame(
                cursor,
                MAX_ACCEPTANCE_RECORD_BYTES,
            )?)?,
        })
    }
}

impl QueryJournalRecord {
    pub fn write_commit(&self) -> Option<&JournalWriteCommit> {
        match self {
            Self::Accepted { write_commit, .. } => write_commit.as_deref(),
            _ => None,
        }
    }

    /// Enter only at the successful guarded CAS. Exact command replay
    /// resolves the original receipt without performing a second transition.
    pub fn bind_write_commit(
        &self,
        cmd: &SourceAuthorityCommand,
        receipt: &SourceAuthorityReceipt,
        applied: PersistedLogId,
        max: u64,
    ) -> Result<Self, CodecError> {
        let mut next = self.clone();
        let Self::Accepted {
            value,
            write_commit,
            terminal_transfer: None,
            ..
        } = &mut next
        else {
            return Err(CodecError::Inconsistent);
        };
        if value.terminal.is_some()
            || write_commit.is_some()
            || cmd.intent_sha256 != receipt.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        let proof = JournalWriteCommit {
            committed_at: applied,
            original: SourceIntentPreimage {
                scope_id: cmd.route.scope_id.clone(),
                operation_id: cmd.operation_id.clone(),
                absolute_deadline: cmd.absolute_deadline,
                intent: cmd.intent.clone(),
            },
        };
        proof.require_receipt(receipt)?;
        *write_commit = Some(Box::new(proof));
        next.encode(applied.index, max)?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests;

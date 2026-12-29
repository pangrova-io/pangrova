// SPDX-License-Identifier: Apache-2.0
//! Join the guarded table publication to its original query. The source
//! receipt stays authoritative. No current head or task report can replace it.
use super::*;
use crate::{
    managed::iceberg::ManagedIcebergCatalogAction,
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
    pub namespace_revision: u64,
    pub metadata_location_sha256: Hash,
}

impl JournalWriteCommit {
    pub(super) fn digest(&self) -> Result<Hash, CodecError> {
        self.original.digest()
    }
    pub(super) fn fingerprint(&self) -> Result<Hash, CodecError> {
        let SourceIntent::ManagedIcebergCatalog(intent) = &self.original.intent else {
            return Err(CodecError::Kind);
        };
        let ManagedIcebergCatalogAction::CommitTable {
            permit: Some(permit),
            ..
        } = &intent.action
        else {
            return Err(CodecError::Kind);
        };
        Ok(permit.commit_fingerprint)
    }

    pub fn generated_work(
        &self,
    ) -> Result<Option<crate::managed::iceberg::GeneratedWork>, CodecError> {
        let SourceIntent::ManagedIcebergCatalog(intent) = &self.original.intent else {
            return Err(CodecError::Kind);
        };
        crate::managed::iceberg::GeneratedWork::for_intent(intent)
    }

    pub fn operation(&self) -> &[u8] {
        &self.original.operation_id
    }

    pub fn require_receipt(
        &self,
        receipt: &SourceAuthorityReceipt,
    ) -> Result<VerifiedWriteCommit, CodecError> {
        let SourceIntent::ManagedIcebergCatalog(intent) = &self.original.intent else {
            return Err(CodecError::Kind);
        };
        let ManagedIcebergCatalogAction::CommitTable {
            permit: Some(permit),
            expected_head_revision,
            ..
        } = &intent.action
        else {
            return Err(CodecError::Kind);
        };
        let SourceOutcome::ManagedIcebergCatalog(outcome) = &receipt.outcome else {
            return Err(CodecError::Kind);
        };
        if receipt.operation_id != self.original.operation_id
            || receipt.intent_sha256 != self.original.digest()?
            || receipt.absolute_deadline != self.original.absolute_deadline
            || receipt.applied_revision != self.committed_at.index
            || !intent.matches_outcome(outcome)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(VerifiedWriteCommit {
            committed_at: self.committed_at,
            operation_id: receipt.operation_id.clone(),
            intent_sha256: receipt.intent_sha256,
            absolute_deadline: receipt.absolute_deadline,
            acceptance_sha256: permit.acceptance_sha256,
            commit_fingerprint: permit.commit_fingerprint,
            table_uuid: outcome.table_uuid,
            expected_head_revision: *expected_head_revision,
            committed_head_revision: outcome.head_revision,
            namespace_revision: outcome.namespace_revision,
            metadata_location_sha256: Sha256::digest(outcome.metadata_location.as_bytes()).into(),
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
        let SourceIntent::ManagedIcebergCatalog(intent) = &self.original.intent else {
            return Err(CodecError::Kind);
        };
        let ManagedIcebergCatalogAction::CommitTable {
            permit: Some(permit),
            ..
        } = &intent.action
        else {
            return Err(CodecError::Kind);
        };
        let at = self.committed_at;
        permit.selection(intent)?;
        if accepted.assignment_statement_sha256.is_some()
            || accepted.original_owner != permit.owner
            || accepted.accepted.acceptance_sha256 != permit.acceptance_sha256
            || accepted.subject.tenant != intent.tenant
            || accepted.subject.principal != intent.principal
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

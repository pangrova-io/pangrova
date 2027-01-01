// SPDX-License-Identifier: Apache-2.0
//! Restore one link to the original preceding immutable BM25 publication and actual INSERT.
//! Current authorization is checked separately when opening a new reader, not inferred from history.
use super::*;
use meta_protocol::{
    journal::{
        acceptance::{query_acceptance_key, QueryJournalRecord},
        provider::MAX_JOURNAL_EVENT_BYTES,
    },
    managed::iceberg::ManagedIcebergCatalogAction,
    source::{
        generation as gen,
        indexing::{
            native::{committed::Origin, Binding},
            rebuild::Work,
        },
        query::{admission_key, OriginalQueryAdmission},
    },
};
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn original_text_successor(
        &mut self,
        b: &Binding,
        o: &Origin,
        issued: u64,
    ) -> io::Result<()> {
        let g = self.generation;
        let i = &b.declaration;
        if o.journal_revision >= issued
            || b.generation() != o.generation
            || o.generation == 0
            || o.attempt(i, b.statement).is_err()
        {
            return Err(err("invalid Native successor issuance"));
        }
        let prior = Binding::key_for(
            g,
            &i.target.tenant,
            &meta_protocol::source::compaction::uuid(&i.index_id),
            &(o.generation - 1).to_string(),
        )
        .map_err(err)?;
        let last = self
            .optional_record(prior)?
            .ok_or_else(|| err("missing predecessor index issuance"))?;
        let SourceRelativeValue::Source(SourceCell::IndexNativeBinding(base)) = last.value else {
            return Err(err("wrong predecessor index issuance"));
        };
        if last.revision != o.predecessor_issued
            || base.generation().checked_add(1) != Some(b.generation())
            || base.root != b.root
            || base.statement != b.statement
            || base.declaration != b.declaration
            || base.digest != o.predecessor
        {
            return Err(err("foreign Native predecessor"));
        }
        let pubrow = self
            .optional_record(
                gen::evidence::publication_key(g, &i.target.tenant, &base.job).map_err(err)?,
            )?
            .ok_or_else(|| err("missing original predecessor publication"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(c)) = pubrow.value else {
            return Err(err("wrong predecessor publication"));
        };
        if pubrow.revision != o.predecessor_published
            || c.binding.tenant != i.target.tenant
            || c.binding.job != base.job
            || c.binding.digest != o.predecessor
            || !matches!(c.record,gen::Record::Published(v) if v.manifest==o.predecessor_manifest && v.reports==o.predecessor_reports)
        {
            return Err(err("foreign predecessor Native publication"));
        }
        let q = &o.writer.execution_id;
        let (_, admission) = OriginalQueryAdmission::decode(
            &self.raw(&admission_key(g, q.as_bytes()).map_err(err)?)?,
        )
        .map_err(err)?;
        let (_, journal) = QueryJournalRecord::decode(
            &self.raw(&query_acceptance_key(g, q).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES,
        )
        .map_err(err)?;
        journal.require_at(self.applied_log).map_err(err)?;
        journal
            .require_original_admission(&admission)
            .map_err(err)?;
        let commit = journal
            .write_commit()
            .ok_or_else(|| err("Native successor missing original table commit"))?;
        let writer = commit.generated_original().map_err(err)?;
        let ManagedIcebergCatalogAction::CommitTable {
            expected_head_revision,
            permit: Some(p),
            ..
        } = &writer.action
        else {
            return Err(err("wrong Native successor source write"));
        };
        if journal.query_id() != q
            || commit.committed_at.index != o.journal_revision
            || p.owner != o.writer
            || p.commit_fingerprint != o.commit_fingerprint
            || Work::original_digest(writer).map_err(err)? != o.proposal
            || Work::target(writer).is_none_or(|t| !Work::physical(&t, &i.target))
            || expected_head_revision.checked_add(1) != Some(o.snapshot.head_revision)
        {
            return Err(err(
                "Native successor differs from committed SQL table write",
            ));
        }
        let header = self
            .optional_record(gen::row_key(g, &i.target.tenant, &b.job, 0).map_err(err)?)?
            .ok_or_else(|| err("missing original successor job"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(h)) = header.value else {
            return Err(err("wrong successor header"));
        };
        let raw = crate::source::generation::verify(g, header.revision, &h, |k| {
            Ok(match self.optional_record(k)? {
                Some(v) => match v.value {
                    SourceRelativeValue::Source(SourceCell::Generation(p)) => {
                        Some((v.revision, *p))
                    }
                    _ => return Err(err("foreign successor page")),
                },
                None => None,
            })
        })?
        .ok_or_else(|| err("incomplete Native successor"))?;
        let submission = h.binding.decode(&raw).map_err(err)?;
        if header.revision != issued || !b.matches(&submission).map_err(err)? {
            return Err(err(
                "successor job differs from its original committed full corpus",
            ));
        }
        Ok(())
    }
}

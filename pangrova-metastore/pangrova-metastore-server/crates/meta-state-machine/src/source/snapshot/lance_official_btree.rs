// SPDX-License-Identifier: Apache-2.0
//! A historic construction receipt cannot authorize a live task after recovery.
//! Reconstruct the original source from each committed SQL publication's verified winners.
use super::*;
use meta_protocol::{
    journal::{
        acceptance::{query_acceptance_key, QueryJournalRecord},
        provider::MAX_JOURNAL_EVENT_BYTES,
    },
    object::ImmutableObjectRef,
    source::{
        lance::{
            self,
            official_btree::{
                claim::{Ledger, SourceCut},
                input::originals,
                logical::Seed,
            },
        },
        ordinary,
        policy::{source_scope_policy_key, SourceScopePolicy},
        qualification::scalar_btree,
        query::{admission_key, OriginalQueryAdmission},
        subject::{source_subject_key, SourceSubjectAttestation},
    },
};
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn btree_projection(
        &mut self,
        table: [u8; 16],
        execution: &str,
        revision: u64,
    ) -> io::Result<(ordinary::Version, source::SourceHead)> {
        let key = Ledger::lookup_key(self.generation, table, execution).map_err(err)?;
        let SourceCell::LanceOfficialBtree(ledger) = self.source(key)? else {
            return Err(err("missing B-tree original publication"));
        };
        if ledger.published_at().map(|at| at.index) != Some(revision) {
            return Err(err("different B-tree publication revision"));
        }
        Ok((
            ledger
                .version()
                .ok_or_else(|| err("absent B-tree version"))?,
            ledger
                .published_head()
                .ok_or_else(|| err("absent B-tree projection"))?,
        ))
    }
    fn original_btree_slot(
        &mut self,
        seal: &[u8; 32],
        n: u32,
    ) -> io::Result<Option<ordinary::Slot>> {
        let Some(rec) =
            self.optional_record(ordinary::key(self.generation, seal, n).map_err(err)?)?
        else {
            return Ok(None);
        };
        let SourceRelativeValue::Source(SourceCell::LanceOrdinarySlot(slot)) = rec.value else {
            return Err(err("wrong B-tree input slot kind"));
        };
        Ok(Some(*slot))
    }
    pub(super) fn check_lance_official_btree(
        &mut self,
        latest: u64,
        ledger: &Ledger,
    ) -> io::Result<()> {
        if ledger.latest().index != latest || !ledger.latest().at_or_before(self.applied_log) {
            return Err(err("invalid B-tree issuance cut"));
        }
        let row = &ledger.original;
        let revision = row.at.index;
        let i = &row.intent;
        let c = &i.source;
        let src = &c.source;
        let owner = &c.owner;
        let g = self.generation;
        let id = src.table_uuid().map_err(err)?;
        if !row.at.at_or_before(self.applied_log) {
            return Err(err("invalid B-tree acceptance cut"));
        }
        let (pr, policy) =
            SourceScopePolicy::decode(&self.raw(&source_scope_policy_key(g).map_err(err)?)?)
                .map_err(err)?;
        if pr >= revision {
            return Err(err("B-tree qualification predates source policy"));
        }
        scalar_btree::historical_pair(
            (&i.builder.worker, &i.builder.report),
            (&i.observer.worker, &i.observer.report),
            row.manifest,
            policy.native_release_signer_sha256,
            self.provider,
        )
        .map_err(err)?;
        for worker in [&row.builder, &row.observer] {
            let historic = self.historical_actor(
                RootActorRole::Worker,
                worker.certificate_sha256,
                worker.enrollment_revision,
                row.at,
            )?;
            if historic.worker_identity().map_err(err)? != worker.fence.identity
                || worker.enrollment_revision > worker.registration_revision
                || worker.registration_revision >= revision
            {
                return Err(err("changed original B-tree qualified process"));
            }
        }
        let actor = self.historical_actor(
            RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            owner.coordinator_enrollment_revision,
            row.at,
        )?;
        if actor.logical_id != owner.owner_id
            || actor.process_incarnation != owner.owner_incarnation
        {
            return Err(err("changed B-tree coordinator"));
        }
        let sql = owner.execution_id.as_bytes();
        let (ar, admit) =
            OriginalQueryAdmission::decode(&self.raw(&admission_key(g, sql).map_err(err)?)?)
                .map_err(err)?;
        let (sr, subject) =
            SourceSubjectAttestation::decode(&self.raw(&source_subject_key(g, sql).map_err(err)?)?)
                .map_err(err)?;
        let (_, journal) = QueryJournalRecord::decode(
            &self.raw(&query_acceptance_key(g, &owner.execution_id).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES,
        )
        .map_err(err)?;
        journal.require_at(self.applied_log).map_err(err)?;
        let accepted = journal
            .accepted()
            .ok_or_else(|| err("missing source B-tree DDL acceptance"))?;
        if ar >= revision
            || sr >= revision
            || subject.query_operation_id != sql
            || subject.original_query_admission_sha256 != admit.commitment().map_err(err)?
            || accepted.original_owner != *owner
            || accepted.accepted.acceptance_sha256 != c.acceptance
            || accepted.subject.tenant != c.actor.tenant
            || accepted.subject.principal != c.actor.principal
            || subject.principal != c.actor.principal
            || subject.tenant != c.actor.tenant
            || subject.statement_sha256 != Seed::from_capture(c).statement_sha256().map_err(err)?
        {
            return Err(err("changed B-tree original signed CREATE"));
        }
        self.catalog_revision(src)?;
        let SourceRelativeValue::Catalog(CatalogCell::Revision(catalog)) = self.related(
            catalog::catalog_revision_key(
                g,
                &src.table.catalog,
                &src.deployment_incarnation,
                src.deployment_revision,
            )
            .map_err(err)?,
        )?
        else {
            return Err(err("B-tree issuance requires its immutable catalog"));
        };
        let (_, d) = self.historical_declaration(id, ar)?;
        if d.source != *src || d.schema_sha256 != row.schema {
            return Err(err("different B-tree declaration/schema"));
        }
        let mut members: Vec<ImmutableObjectRef> = Vec::new();
        let mut parent: Option<ordinary::OrdinaryRoot> = None;
        let mut total_rows = 0u64;
        for ver in 1..=c.version {
            let Some(entry) =
                self.optional_record(ordinary::version_key(g, id, ver).map_err(err)?)?
            else {
                return Err(err("missing prior B-tree native version"));
            };
            let SourceRelativeValue::Source(SourceCell::LanceVersion(v)) = entry.value else {
                return Err(err("wrong B-tree version kind"));
            };
            let SourceCell::LancePublication(p) =
                self.source(ordinary::publication_key(g, &v.execution).map_err(err)?)?
            else {
                return Err(err("wrong B-tree publication kind"));
            };
            if entry.revision > ar
                || v.version != ver
                || p.source != *src
                || ordinary::Version::accepted(&p).map_err(err)? != v
                || p.original.query.expected_head_revision != ver
            {
                return Err(err("B-tree source version no longer matches its commit"));
            }
            let (_, jr) = QueryJournalRecord::decode(
                &self.raw(&query_acceptance_key(g, &v.execution).map_err(err)?)?,
                MAX_JOURNAL_EVENT_BYTES,
            )
            .map_err(err)?;
            jr.require_at(self.applied_log).map_err(err)?;
            jr.write_commit()
                .ok_or_else(|| err("missing original B-tree parent SQL write"))?
                .require_lance_pair(&p)
                .map_err(err)?;
            for winner in &p.original.winners {
                let txn = self
                    .original_btree_slot(&winner.seal, 0)?
                    .ok_or_else(|| err("missing B-tree elected transaction"))?;
                let allocation = &txn.issue.allocation;
                if !p.original.source_matches(allocation).map_err(err)?
                    || allocation.source != *src
                    || allocation.schema != row.schema
                    || allocation.manifest.as_ref() != parent.as_ref().map(|x| &x.manifest)
                    || parent
                        .as_ref()
                        .is_some_and(|x| x.payload_sha256 != allocation.source_digest)
                    || txn.issue.empty != (winner.rows == 0)
                    || !matches!(&txn.phase,ordinary::Phase::Verified(x) if x.content_sha256==winner.transaction)
                {
                    return Err(err("changed original B-tree winner"));
                }
                total_rows = total_rows
                    .checked_add(winner.rows)
                    .ok_or_else(|| err("B-tree row overflow"))?;
                let first = self.original_btree_slot(&winner.seal, 1)?;
                if txn.issue.empty {
                    if first.is_some() {
                        return Err(err("empty B-tree winner has DATA"));
                    }
                    continue;
                }
                let first = first.ok_or_else(|| err("missing B-tree DATA roster"))?;
                let last = first.tail;
                if last == 0 || last > allocation.files || members.len() + last as usize > 256 {
                    return Err(err("unbounded B-tree original DATA"));
                }
                for pos in 1..=last {
                    let slot = if pos == 1 {
                        first.clone()
                    } else {
                        self.original_btree_slot(&winner.seal, pos)?
                            .ok_or_else(|| err("missing original B-tree DATA slot"))?
                    };
                    if slot.issue.index != pos || !txn.owns(&slot) {
                        return Err(err("B-tree original DATA belongs to another transaction"));
                    }
                    let ordinary::Phase::Verified(file) = slot.phase else {
                        return Err(err("unverified B-tree DATA"));
                    };
                    members.push(file);
                }
                if last < allocation.files
                    && self.original_btree_slot(&winner.seal, last + 1)?.is_some()
                {
                    return Err(err("truncated B-tree original DATA roster"));
                }
            }
            if total_rows != p.original.rows {
                return Err(err("changed B-tree original row count"));
            }
            parent = Some(p.root().map_err(err)?);
        }
        let root = parent.ok_or_else(|| err("missing positive B-tree parent"))?;
        if root.fingerprint != c.fingerprint
            || root.manifest.content_sha256 != row.manifest
            || members.len() != row.count as usize
            || originals(src, &members) != Some(row.membership)
        {
            return Err(err("changed original B-tree immutable source roster"));
        }
        if let Some(published) = ledger.published_at() {
            let expected = ledger
                .version()
                .ok_or_else(|| err("missing B-tree published version"))?;
            let index = self
                .optional_record(expected.key(g).map_err(err)?)?
                .ok_or_else(|| err("missing B-tree version index"))?;
            if index.revision != published.index
                || !matches!(index.value,SourceRelativeValue::Source(SourceCell::LanceVersion(v)) if v==expected)
                || self
                    .optional_record(
                        ordinary::publication_key(g, &owner.execution_id).map_err(err)?,
                    )?
                    .is_some()
            {
                return Err(err("detached or ambiguous B-tree version index"));
            }
            let expected = ledger
                .published_head()
                .ok_or_else(|| err("missing B-tree published source"))?;
            let key = lance::declaration_key(g, id).map_err(err)?;
            let (at, h) = match self.source(key)? {
                SourceCell::LanceDeclaration(slot)
                    if matches!(*slot, lance::Slot::RetiredPublished { .. }) =>
                {
                    let lance::Slot::RetiredPublished {
                        published: at,
                        head,
                        ..
                    } = *slot
                    else {
                        return Err(err("wrong retired B-tree head"));
                    };
                    (at, *head)
                }
                _ => {
                    if let Some(bound) = self.current_binding(src)? {
                        (bound.published, bound.head)
                    } else {
                        let current = self
                            .optional_record(source::source_head_key(g, src).map_err(err)?)?
                            .ok_or_else(|| err("missing B-tree current head"))?;
                        let SourceRelativeValue::Source(SourceCell::Head(h)) = current.value else {
                            return Err(err("wrong B-tree parent type"));
                        };
                        (current.revision, h)
                    }
                }
            };
            if h.source != expected.source
                || h.version < expected.version
                || at < published.index
                || (h.version == expected.version && (at != published.index || h != expected))
            {
                return Err(err("B-tree publication not linked to original table"));
            }
        }
        ledger
            .validate(SourceCut {
                parent: &root,
                data: &members,
                rows: total_rows,
                catalog_fingerprint: catalog.configuration_fingerprint_sha256,
            })
            .ok_or_else(|| err("invalid B-tree issuance or provider transcript"))
    }
}

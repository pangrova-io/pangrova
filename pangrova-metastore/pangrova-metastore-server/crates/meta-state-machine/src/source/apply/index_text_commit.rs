// SPDX-License-Identifier: Apache-2.0
//! Advance an already-published pure BM25 generation from the original Iceberg write journal.
//! The mutable discovery row, stale public name, client recipe and a SQL string each grant nothing.
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    journal::{
        acceptance::{query_acceptance_key, QueryJournalRecord},
        provider::MAX_JOURNAL_EVENT_BYTES,
    },
    managed::iceberg::{
        IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose,
        ManagedIcebergCatalogAction,
    },
    source::{
        generation as gen,
        indexing::{
            self,
            build::{Action, Intent, Outcome},
            native::{
                committed::{Origin, Request},
                Binding,
            },
            rebuild::{Reconcile, Work},
        },
    },
};

struct SelectedText {
    old: Binding,
    directory: indexing::Directory,
    origin: Origin,
    roster: [u8; 32],
    until: InstantValue,
    policy: meta_protocol::source::acl::IcebergReadPolicy,
    root_uri: String,
    catalog_sha256: [u8; 32],
}
fn select(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    cert: [u8; 32],
    table: [u8; 16],
    i: &Intent,
    proof: &Reconcile,
    now: InstantValue,
) -> io::Result<Option<SelectedText>> {
    if cert != i.owner.certificate
        || table == [0; 16]
        || i.owner.attempt != meta_protocol::source::compaction::uuid(&proof.attempt)
    {
        return Ok(None);
    }
    let Some(actor) = s.coordinator_owner_purpose(
        cert,
        i.owner.enrollment,
        &i.owner.coordinator,
        &i.owner.incarnation,
        route,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let Some(term) = s.leadership(
        route,
        LeadershipPurpose::TableMaintenance {
            table_id: table,
            attempt_id: proof.attempt,
        },
        proof.epoch,
        now,
    )?
    else {
        return Ok(None);
    };
    if term.holder.identity.coordinator_id != i.owner.coordinator
        || term.holder.identity.incarnation != i.owner.incarnation
    {
        return Ok(None);
    }
    let g = s.generation;
    let mut k = Work::all_prefix(g).map_err(err)?;
    k.extend(table);
    let Some((wcut, SourceCell::IndexRebuildWork(w))) = s.table_cell::<SourceCell>(k)? else {
        return Ok(None);
    };
    if wcut != proof.revision
        || w.target.table_uuid != table
        || w.proposal != proof.proposal
        || !w.indices.contains(&i.id)
    {
        return Ok(None);
    }
    let t = &w.target;
    let Some(raw) = s.get(query_acceptance_key(g, &w.owner.execution_id).map_err(err)?)? else {
        return Ok(None);
    };
    let (jcut, j) = QueryJournalRecord::decode(&raw, MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
    prior(jcut, s.previous)?;
    j.require_at(s.applied).map_err(err)?;
    let Some(commit) = j.write_commit() else {
        return Ok(None);
    };
    let writer = commit.generated_original().map_err(err)?;
    if j.query_id() != w.owner.execution_id
        || commit.committed_at.index != wcut
        || !w.matches_original(writer).map_err(err)?
    {
        return Ok(None);
    }
    let ManagedIcebergCatalogAction::CommitTable {
        next_metadata_location,
        ..
    } = &writer.action
    else {
        return Ok(None);
    };
    let Some(SourceCell::Index(dir)) = s.source(indexing::key(g, t).map_err(err)?)? else {
        return Ok(None);
    };
    if dir.root_sha256 != w.directory_root
        || dir.revision < w.directory_revision
        || !Work::physical(t, &dir.target)
    {
        return Ok(None);
    }
    let Some(row) = dir.rows.iter().find(|r| {
        r.identity.index_id == i.id.index
            && !r.identity.dropped
            && r.identity.generation == i.id.generation
    }) else {
        return Ok(None);
    };
    if row.definition.kind != 2 || row.definition.snapshot.head_revision >= w.committed_head {
        return Ok(None);
    }
    let k = Binding::key_for(
        g,
        &t.tenant,
        &meta_protocol::source::compaction::uuid(&i.id.index),
        &i.id.generation.to_string(),
    )
    .map_err(err)?;
    let Some((issued, SourceCell::IndexNativeBinding(old))) = s.table_cell::<SourceCell>(k)? else {
        return Ok(None);
    };
    if old.root != dir.root_sha256
        || old.declaration.index_id != i.id.index
        || old.generation() != i.id.generation
        || old.definition().as_ref() != Some(&row.definition)
        || old.declaration.principal != row.principal
        || old.declaration.generation != 0
        || !Work::physical(&old.declaration.target, t)
    {
        return Ok(None);
    }
    let Some(signed) = s.subject(old.declaration.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if signed.tenant != t.tenant
        || signed.principal != row.principal
        || signed.statement_sha256 != old.statement
        || signed.query_operation_id != old.declaration.owner.execution_id.as_bytes()
    {
        return Ok(None);
    }
    let Some(previous) = crate::source::generation::original(s, &t.tenant, &old.job)? else {
        return Ok(None);
    };
    let old_job = gen::Submission::decode(&previous).map_err(err)?;
    if !old.matches(&old_job).map_err(err)? || !super::generation::permits(s, &old_job)? {
        return Ok(None);
    }
    let Some((published, SourceCell::Generation(p))) = s.table_cell::<SourceCell>(
        gen::evidence::publication_key(g, &t.tenant, &old.job).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let gen::Record::Published(v) = p.record else {
        return Ok(None);
    };
    if p.binding.tenant != t.tenant
        || p.binding.job != old.job
        || p.binding.digest != old.digest
        || v.at > now
        || issued >= published
        || published >= wcut
    {
        return Ok(None);
    }
    let Some(target) = crate::source::table::identity::binding(s, t, &row.principal, true)? else {
        return Ok(None);
    };
    let Some(AclCell::AuthorizationRevision(acl)) = s.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    if target.root_sha256 != old.root || target.catalog_revision != old.declaration.catalog_revision
    {
        return Ok(None);
    }
    let Some(meta_protocol::source::catalog::CatalogCell::Current(catalog)) = s.catalog(
        meta_protocol::source::catalog::catalog_current_key(g, &t.catalog).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if catalog.name != t.catalog
        || catalog.incarnation != t.catalog_incarnation
        || catalog.revision != target.catalog_revision
        || catalog.provider != "iceberg"
        || catalog.configuration_fingerprint_sha256 == [0; 32]
    {
        return Ok(None);
    }
    let until = term.valid_through.min(actor);
    let q = IcebergInputRequest {
        tenant: t.tenant.clone(),
        principal: row.principal.clone(),
        authorization_revision: acl,
        catalog: t.catalog.clone(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: target.catalog_revision,
        schema: t.schema.clone(),
        table: t.table.clone(),
        table_uuid: Some(table),
        snapshot: None,
        purpose: IcebergReadPurpose::Select,
    };
    let Some(input) = crate::source::read::select_iceberg_input(s, &q, now, until, false)? else {
        return Ok(None);
    };
    if input.table.head_revision != w.committed_head
        || input.snapshot.head_revision != w.committed_head
        || input.table.metadata_location != *next_metadata_location
        || !matches!(input.provenance, IcebergInputProvenance::SignedMetadata)
        || input.table.column_tags.requires_mask()
        || input.policy.row_filter.is_some()
        || input.policy.members.is_empty()
        || input.policy.columns.is_empty()
        || input
            .policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
        || row
            .definition
            .columns
            .iter()
            .any(|f| !input.policy.columns.iter().any(|c| c.name == *f))
    {
        return Ok(None);
    }
    let Some(generation) =
        i.id.generation
            .checked_add(1)
            .filter(|n| *n <= i32::MAX as u32)
    else {
        return Ok(None);
    };
    let origin = Origin {
        generation,
        predecessor: old.digest,
        predecessor_issued: issued,
        predecessor_published: published,
        predecessor_manifest: v.manifest,
        predecessor_reports: v.reports,
        journal_revision: wcut,
        proposal: w.proposal,
        commit_fingerprint: w.commit_fingerprint,
        writer: w.owner.clone(),
        snapshot: input.snapshot,
    };
    if origin.attempt(&old.declaration, old.statement).is_err() || s.exhausted {
        return Ok(None);
    }
    Ok(Some(SelectedText {
        old: *old,
        directory: *dir,
        origin,
        roster: input.policy.roster_sha256().map_err(err)?,
        until: until.min(input.valid_through),
        policy: input.policy,
        root_uri: input.table.location,
        catalog_sha256: catalog.configuration_fingerprint_sha256,
    }))
}
pub(in crate::source) fn locate(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    cert: [u8; 32],
    table: [u8; 16],
    i: &Intent,
    now: InstantValue,
) -> io::Result<Option<Option<Vec<u8>>>> {
    let Action::ReconcileCommit(proof) = &i.action else {
        return Ok(None);
    };
    let Some(v) = select(s, route, cert, table, i, proof, now)? else {
        return Ok((!s.exhausted).then_some(None));
    };
    let t = &v.directory.target;
    let mut out = vec![2];
    out.extend(t.table_uuid);
    out.extend(i.id.index);
    out.extend(v.origin.generation.to_be_bytes());
    for text in [
        &t.tenant,
        &t.catalog,
        &t.catalog_incarnation,
        &t.schema,
        &t.table,
        &v.old.declaration.principal,
    ] {
        out.extend(u16::try_from(text.len()).map_err(err)?.to_be_bytes());
        out.extend(text.as_bytes());
    }
    out.extend(
        v.origin
            .attempt(&v.old.declaration, v.old.statement)
            .map_err(err)?,
    );
    out.extend(v.roster);
    out.extend(v.origin.snapshot.head_revision.to_be_bytes());
    out.extend(v.origin.snapshot.snapshot_id.to_be_bytes());
    out.extend(v.origin.snapshot.head_sha256);
    Ok(Some(Some(out)))
}
pub(in crate::source) fn authorize(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    i: &Intent,
    req: &Request,
    now: InstantValue,
) -> io::Result<Option<(SourceAuthorization, indexing::Directory, Binding)>> {
    let Some(v) = select(s, route, i.owner.certificate, req.table, i, &req.proof, now)? else {
        return Ok(None);
    };
    if req.attempt
        != v.origin
            .attempt(&v.old.declaration, v.old.statement)
            .map_err(err)?
        || req.launch.roster != v.roster
        || req.launch.protected_until <= now
        || !super::generation::permits(s, &req.launch.submission)?
        || !indexing::native::bm25::owns_complete_input(
            &req.launch.submission,
            &v.policy,
            &v.origin.snapshot,
            &v.root_uri,
            v.old.declaration.catalog_revision,
            &v.catalog_sha256,
        )
    {
        return Ok(None);
    }
    let Ok(binding) = Binding::from_commit(&v.old, v.origin, &req.launch) else {
        return Ok(None);
    };
    if s.source(binding.key(s.generation).map_err(err)?)?.is_some() || s.exhausted {
        return Ok(None);
    }
    let mut dir = v.directory;
    let Some(row) = dir.rows.iter_mut().find(|r| {
        r.identity.index_id == i.id.index
            && r.identity.generation == i.id.generation
            && !r.identity.dropped
    }) else {
        return Ok(None);
    };
    row.identity.generation = binding.generation();
    row.definition = binding
        .definition()
        .ok_or_else(|| err("missing original BM25 schema"))?;
    row.updated = now;
    Ok(Some((
        SourceAuthorization {
            expires_at: Some(v.until),
        },
        dir,
        binding,
    )))
}
impl Transition<'_> {
    pub(super) fn commit_native_text(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &Intent,
        req: &Request,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, mut dir, b)) = authorize(s, &cmd.route, i, req, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        dir.revision = revision;
        let mut changes = super::generation::create_index(s, &req.launch.submission, revision)?;
        if changes.is_empty() {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
        }
        changes.extend(source_rows(
            s.generation,
            revision,
            vec![
                SourceCell::Index(Box::new(dir)),
                SourceCell::IndexNativeBinding(Box::new(b)),
            ],
        )?);
        if s.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::IndexBuild(Outcome {
                    operation: i.digest().map_err(err)?,
                    accepted: true,
                    heartbeat: None,
                }),
            },
        })
    }
}

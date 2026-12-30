// SPDX-License-Identifier: Apache-2.0
//! Discover index rebuilds only in the transaction that creates the original write journal.
//! The table-local slot is a bounded coalescing hint, not a maintenance authority.
use super::*;
use meta_protocol::{
    managed::iceberg::ManagedIcebergCatalogIntent,
    source::indexing::{self, rebuild::Work},
};

pub(super) fn discover(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let Some(target) = Work::target(intent) else {
        return Ok(Vec::new());
    };
    let current = selected.source(indexing::key(selected.generation, &target).map_err(err)?)?;
    if selected.exhausted {
        return Err(PlanError::Denied);
    }
    let directory = match current {
        None => return Ok(Vec::new()),
        Some(SourceCell::Index(d)) => d,
        _ => return Err(err("invalid committed index directory").into()),
    };
    let Some(mut work) = Work::select(intent, &directory).map_err(err)? else {
        return Ok(Vec::new());
    };
    // A historical logical-only native declaration is not a physical predecessor.
    // Do not create unrecoverable work, or block a real data commit because an old
    // index had no qualified generation. Corrupt actual siblings still fail closed.
    let mut originals=Vec::with_capacity(work.indices.len());
    for id in &work.indices {
        let Some(row)=directory.rows.iter().find(|r|r.identity.index_id==id.index) else{return Err(err("unknown index in original commit").into());};
        if row.definition.kind==2 {
            let key=indexing::native::Binding::key_for(selected.generation,&target.tenant,
                &meta_protocol::source::compaction::uuid(&id.index),&id.generation.to_string()).map_err(err)?;
            match selected.table_cell::<SourceCell>(key)? {
                Some((at,SourceCell::IndexNativeBinding(b))) if at<=directory.revision && b.generation()==id.generation &&
                    b.root==work.directory_root&&b.declaration.index_id==id.index&&Work::physical(&target,&b.declaration.target)&&
                    b.definition().as_ref()==Some(&row.definition)=>{
                        if b.declaration.generation!=0{continue;} // explicit ALTER is not the originating CREATE
                    },
                None=>continue,
                _=>return Err(err("foreign Native index predecessor in table commit").into()),
            }
        }
        originals.push(id.clone());
    }
    if selected.exhausted {return Err(PlanError::Denied);}
    if originals.is_empty(){return Ok(Vec::new());}
    work.indices=originals;
    let key = work.key(selected.generation).map_err(err)?;
    let prior = selected.table_cell::<SourceCell>(key.clone())?;
    if selected.exhausted {
        return Err(PlanError::Denied);
    }
    match prior {
        None => {}
        Some((v, SourceCell::IndexRebuildWork(previous)))
            if v < revision
                && Work::physical(&previous.target, &work.target)
                && previous.directory_root == work.directory_root
                && previous.directory_revision <= work.directory_revision
                && previous.committed_head < work.committed_head => {}
        _ => return Err(err("non-monotonic committed index work").into()),
    }
    let bytes = SourceCell::IndexRebuildWork(Box::new(work))
        .encode(revision)
        .map_err(err)?;
    Ok(vec![Change::Put(key, bytes)])
}

use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    journal::{
        acceptance::{QueryJournalRecord, query_acceptance_key},
        provider::MAX_JOURNAL_EVENT_BYTES,
    },
    managed::iceberg::{IcebergInputRequest, IcebergReadPurpose, ManagedIcebergCatalogAction},
    source::indexing::{
        Directory,
        build::{Build, Intent},
        rebuild::Reconcile,
    },
};

pub(in crate::source) struct Successor {
    pub directory: Directory,
    pub build: Build,
    pub already_issued: bool,
    pub refresh_grant: bool,
}
impl Successor {
    pub(super) fn changes(mut self, g: u64, revision: u64) -> io::Result<Vec<Change>> {
        if self.already_issued {
            return if self.refresh_grant {
                source_rows(
                    g,
                    revision,
                    vec![SourceCell::IndexBuild(Box::new(self.build))],
                )
            } else {
                Ok(Vec::new())
            };
        }
        self.directory.revision = revision;
        source_rows(
            g,
            revision,
            vec![
                SourceCell::Index(Box::new(self.directory)),
                SourceCell::IndexBuild(Box::new(self.build)),
            ],
        )
    }
}

/// Select the work, original accepted journal, current table lease, current ACL, current signed
/// physical input and exact predecessor together. No SQL identity is re-created for the writer.
pub(super) fn successor(
    selected: &mut Selected<'_, '_>,
    i: &Intent,
    proof: &Reconcile,
    old: &Build,
    route: &MetaScopeRoute,
    now: InstantValue,
    until: InstantValue,
) -> io::Result<Option<(InstantValue, Successor)>> {
    let g = selected.generation;
    let Some((v, SourceCell::IndexRebuildWork(work))) =
        selected.table_cell::<SourceCell>(Work::target_key(g, &old.target).map_err(err)?)?
    else {
        return Ok(None);
    };
    if proof.revision != v
        || proof.proposal != work.proposal
        || !work.indices.contains(&i.id)
        || work.directory_root != old.root
        || !Work::physical(&work.target, &old.target)
        || i.owner.attempt != meta_protocol::source::compaction::uuid(&proof.attempt)
    {
        return Ok(None);
    }
    let Some(term) = selected.leadership(
        route,
        LeadershipPurpose::TableMaintenance {
            table_id: work.target.table_uuid,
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
    let key = query_acceptance_key(g, &work.owner.execution_id).map_err(err)?;
    let Some(raw) = selected.get(key)? else {
        return Ok(None);
    };
    let (journal_revision, journal) =
        QueryJournalRecord::decode(&raw, MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
    prior(journal_revision, selected.previous)?;
    journal.require_at(selected.applied).map_err(err)?;
    let Some(commit) = journal.write_commit() else {
        return Ok(None);
    };
    let original = commit.generated_original().map_err(err)?;
    if journal.query_id() != work.owner.execution_id
        || commit.committed_at.index != v
        || !work.matches_original(original).map_err(err)?
    {
        return Ok(None);
    }
    let ManagedIcebergCatalogAction::CommitTable {
        next_metadata_location,
        ..
    } = &original.action
    else {
        return Ok(None);
    };
    let Some(SourceCell::Index(directory)) =
        selected.source(indexing::key(g, &work.target).map_err(err)?)?
    else {
        return Ok(None);
    };
    let mut directory = *directory;
    if directory.revision < work.directory_revision || !old.matches(&directory) {
        return Ok(None);
    }
    let Some(row) = directory
        .rows
        .iter_mut()
        .find(|r| r.identity.index_id == old.id.index)
    else {
        return Ok(None);
    };
    let Some(n) =
        i.id.generation
            .checked_add(1)
            .filter(|n| *n <= i32::MAX as u32)
    else {
        return Ok(None);
    };
    if row.identity.dropped
        || row.principal != old.principal
        || row.updated > now
        || ![i.id.generation, n].contains(&row.identity.generation)
    {
        return Ok(None);
    }
    let Some(current) =
        crate::source::table::identity::binding(selected, &work.target, &row.principal, true)?
    else {
        return Ok(None);
    };
    let Some(AclCell::AuthorizationRevision(auth)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    if work.directory_root != current.root_sha256 {
        return Ok(None);
    }
    let t = &work.target;
    let q = IcebergInputRequest {
        tenant: t.tenant.clone(),
        principal: row.principal.clone(),
        authorization_revision: auth,
        catalog: t.catalog.clone(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: current.catalog_revision,
        schema: t.schema.clone(),
        table: t.table.clone(),
        table_uuid: Some(t.table_uuid),
        snapshot: None,
        purpose: IcebergReadPurpose::Select,
    };
    if q.validate().is_err() {
        return Ok(None);
    }
    let Some(input) = crate::source::read::select_iceberg_input(
        selected,
        &q,
        now,
        until.min(term.valid_through),
        false,
    )?
    else {
        return Ok(None);
    };
    if input.table.head_revision != work.committed_head
        || input.snapshot.head_revision != work.committed_head
        || input.table.metadata_location != *next_metadata_location
        || input.table.column_tags.requires_mask()
        || input.policy.row_filter.is_some()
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
    let already = row.identity.generation == n;
    let mut successor = old.clone();
    successor.id.generation = n;
    successor.claim = None;
    successor.grant = Some(indexing::rebuild::Grant {
        holder: i.owner.clone(),
        proof: proof.clone(),
        execution: work.owner.execution_id.clone(),
    });
    let mut refresh_grant = false;
    successor.target = t.clone();
    successor.definition.snapshot = input.snapshot;
    if already && row.definition != successor.definition || !already && old.claim.is_some() {
        return Ok(None);
    }
    let existing = selected.source(successor.id.key(g).map_err(err)?)?;
    if already {
        let Some(SourceCell::IndexBuild(b)) = existing else {
            return Ok(None);
        };
        if b.grant.as_ref().is_none_or(|grant| {
            grant.proof.revision != proof.revision
                || grant.proof.proposal != proof.proposal
                || grant.execution != work.owner.execution_id
        }) {
            // An explicit SQL REBUILD is not the successor issued for this original journal.
            return Ok(None);
        }
        if b.id != successor.id
            || b.target != successor.target
            || b.definition != successor.definition
            || b.root != old.root
            || b.principal != old.principal
        {
            return Ok(None);
        }
        // The durable publication is the completion acknowledgement. Renewing a
        // finished build grant on every scan needlessly mutates a sole historical owner.
        // Keep checking the actual work and lease above: their absence never means success.
        let current = selected.table_cell::<SourceCell>(
            indexing::publication::head_key(g,&successor.id.index).map_err(err)?)?;
        let complete = match current {
            Some((rev, SourceCell::IndexHead(h))) if h.id == successor.id => {
                let Some((published,SourceCell::IndexHistory(history)))=selected.table_cell::<SourceCell>(
                    indexing::publication::history_key(g,&successor.id).map_err(err)?)? else{return Ok(None)};
                if rev!=published || rev!=h.revision || history.head().map_err(err)?!=h
                    || history.intent.id!=b.id || history.intent.kind!=b.definition.kind
                    || history.intent.snapshot!=b.definition.snapshot || history.intent.snapshot!=successor.definition.snapshot
                    || history.intent.claim_revision<=v || history.revision<=history.intent.claim_revision {return Ok(None)}
                true
            }
            Some((_,SourceCell::IndexHead(_)))|None=>false,
            Some(_)=>return Err(err("wrong committed index head")),
        };
        refresh_grant = !complete && b.grant != successor.grant;
        if refresh_grant && b.claim.is_some() { return Ok(None) }
        if complete { successor=(*b).clone() }
    } else if existing.is_some() {
        return Ok(None);
    }
    if !already {
        row.definition = successor.definition.clone();
        row.identity.generation = n;
        row.updated = now;
        directory.target = t.clone();
    }
    Ok((!selected.exhausted).then_some((
        until.min(term.valid_through).min(input.valid_through),
        Successor {
            directory,
            build: successor,
            already_issued: already,
            refresh_grant,
        },
    )))
}

/// Re-select the still-current table term on every new physical operation and publication
/// of a commit-derived successor. Closing an old physical pin is handled separately.
pub(super) fn physical_term(
    selected: &mut Selected<'_, '_>,
    b: &Build,
    o: &indexing::build::Owner,
    route: &MetaScopeRoute,
    now: InstantValue,
    until: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some(grant) = &b.grant else {
        return Ok(Some(until));
    };
    let h = &grant.holder;
    if h.certificate != o.certificate
        || h.enrollment != o.enrollment
        || h.coordinator != o.coordinator
        || h.incarnation != o.incarnation
    {
        return Ok(None);
    }
    Ok(selected
        .leadership(
            route,
            LeadershipPurpose::TableMaintenance {
                table_id: b.target.table_uuid,
                attempt_id: grant.proof.attempt,
            },
            grant.proof.epoch,
            now,
        )?
        .filter(|term| {
            term.holder.identity.coordinator_id == h.coordinator
                && term.holder.identity.incarnation == h.incarnation
        })
        .map(|t| until.min(t.valid_through)))
}

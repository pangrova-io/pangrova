// SPDX-License-Identifier: Apache-2.0
//! A Dataset takes its own bounded, immutable source capture. No SELECT owner or publisher identity is reused.
use super::*;
use crate::source::apply::generation::reader::{self, SourceSelection};
use meta_protocol::source::{
    acl::TableIdentity,
    session::SqlOwner,
    training::{Hold, IcebergOriginal},
};

pub(in crate::source) fn selection(
    row: &Row,
    hold: &Hold,
    revision: u64,
) -> io::Result<SourceSelection> {
    let id = hold
        .iceberg
        .as_ref()
        .ok_or_else(|| err("missing original Iceberg Dataset capture"))?;
    let parts: Vec<_> = hold.source.split('.').collect();
    let [catalog, schema, table] = parts.as_slice() else {
        return Err(err("invalid Dataset source name"));
    };
    Ok(SourceSelection {
        subject: SqlOwner {
            tenant: row.id.tenant.clone(),
            principal: row.principal.clone(),
        },
        table: TableIdentity {
            tenant: row.id.tenant.clone(),
            catalog: (*catalog).into(),
            schema: (*schema).into(),
            table: (*table).into(),
        },
        authorization_revision: revision,
        incarnation: id.incarnation.clone(),
        catalog_revision: id.catalog_revision,
        uuid: id.table,
        snapshot: id.snapshot,
        declaration: id.declaration,
    })
}

pub(super) fn capture(
    selected: &mut Selected<'_, '_>,
    row: &Row,
) -> Result<Vec<IcebergOriginal>, PlanError> {
    let mut captures = Vec::new();
    for h in &row.holds {
        if h.iceberg.is_none() {
            continue;
        }
        let Some(AclCell::AuthorizationRevision(revision)) =
            selected.acl(AclIdentity::AuthorizationRevision)?
        else {
            return Err(PlanError::Denied);
        };
        let r = selection(row, h, revision)?;
        let Some((head, work, shape)) = reader::authorized_original(selected, &r, None)? else {
            return Err(PlanError::Denied);
        };
        captures.push(IcebergOriginal {
            dataset: row.id.clone(),
            source: h.source.clone(),
            hold: h.identity,
            work: *work,
            metadata: head.metadata.content_sha256,
            grant_shape: shape,
            authorization_revision: revision,
        });
    }
    Ok(captures)
}

use meta_protocol::source::generation::{self as gen, dataset, Binding, Record};
struct Pins(Vec<gen::Cell>);
impl LogicalRow for Pins {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        self.0
            .iter()
            .cloned()
            .map(|c| SourceCell::Generation(Box::new(c)))
            .collect()
    }
}
fn pair(b: &Binding, h: &dataset::Hold) -> Pins {
    Pins(
        [false, true]
            .into_iter()
            .map(|v| gen::Cell {
                binding: b.clone(),
                record: Record::Dataset(v, Box::new(h.clone())),
            })
            .collect(),
    )
}
fn live(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    h: &Hold,
    target: &str,
) -> io::Result<Option<(Binding, dataset::Hold)>> {
    let Some(id) = &h.iceberg else {
        return Ok(None);
    };
    if h.phase != 3 || row.intent.is_empty() || !id.targets.iter().any(|c| c == target) {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::TrainingDataset(source)) = selected
        .source(IcebergOriginal::key_for(selected.generation, &row.id, &h.source).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Cell::IcebergOriginal(o) = *source else {
        return Ok(None);
    };
    if o.dataset != row.id
        || o.source != h.source
        || o.hold != h.identity
        || o.authorization_revision != revision
    {
        return Ok(None);
    }
    let r = selection(row, h, revision)?;
    let prior = reader::PriorSource {
        work: &o.work,
        metadata: o.metadata,
        grant_shape: Some(o.grant_shape),
    };
    let Some((head, work, _shape)) = reader::authorized_original(selected, &r, Some(&prior))?
    else {
        return Ok(None);
    };
    let Some((binding, publication)) = reader::publication(selected, &r, target, head, work)?
    else {
        return Ok(None);
    };
    Ok(Some((
        binding,
        dataset::Hold {
            dataset: row.id.clone(),
            source: h.source.clone(),
            target: target.to_owned(),
            source_hold: h.identity,
            intent: meta_common::digest::sha256(&row.intent),
            publication,
        },
    )))
}

/// Acquire both independent holds in the very CAS that records confirmed physical source ownership.
pub(super) fn transitions(
    selected: &mut Selected<'_, '_>,
    before: &Row,
    row: &Row,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let mut changes = Vec::new();
    let releasing = before.control.stage == 5 && row.control.stage == 6;
    for (old, h) in before.holds.iter().zip(&row.holds) {
        let Some(id) = &h.iceberg else { continue };
        let acquired = old.phase == 2 && h.phase == 3;
        if !acquired && !releasing {
            continue;
        }
        for target in &id.targets {
            if acquired {
                let (b, original) = live(selected, row, h, target)?.ok_or(PlanError::Denied)?;
                let pins = pair(&b, &original);
                changes.extend(
                    selected
                        .plan_row(None, Some(&pins), revision)?
                        .ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))?,
                );
            } else {
                let key = dataset::Hold::primary(selected.generation, &row.id, &h.source, target)
                    .map_err(err)?;
                let Some(SourceCell::Generation(primary)) = selected.source(key)? else {
                    if h.phase == 3 || selected.exhausted {
                        return Err(PlanError::Denied);
                    }
                    continue;
                };
                let Record::Dataset(false, v) = &primary.record else {
                    return Err(PlanError::Denied);
                };
                if v.dataset != row.id
                    || v.source != h.source
                    || v.target != *target
                    || v.source_hold != h.identity
                    || v.intent != meta_common::digest::sha256(&row.intent)
                    || before.control.reads.iter().any(|r| r.status != 3)
                    || !before.control.job.is_empty()
                        && retention::disposition(selected, before)? == retention::Export::Waiting
                {
                    return Err(PlanError::Denied);
                }
                let pins = pair(&primary.binding, v);
                changes.extend(
                    selected
                        .plan_row(Some(&pins), None, revision)?
                        .ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))?,
                );
            }
        }
    }
    Ok(changes)
}
pub(in crate::source) fn reader_authorized(
    selected: &mut Selected<'_, '_>,
    row: &Row,
    now: InstantValue,
) -> io::Result<bool> {
    let Some(owned) = load_acl(selected, &row.id.tenant, &row.principal)? else {
        return Ok(false);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    let Ok(grants) = acl.scope_privileges(&row.principal, &row.id.tenant) else {
        return Ok(false);
    };
    if grants
        .require(
            &row.id.catalog,
            Some(&row.id.schema),
            Some(&row.id.dataset),
            "ALTER",
        )
        .is_err()
        || !allowed(row, &grants)
        || !media_authorized(selected, row, &acl)?
        || !lineage::sources(selected, row, &acl, &grants)?
        || !lineage::authorized(selected, row, &acl, now, false)?
    {
        return Ok(false);
    }
    Ok(!selected.exhausted)
}

fn held_pair(
    selected: &mut Selected<'_, '_>,
    binding: &Binding,
    original: &dataset::Hold,
    revision: u64,
) -> io::Result<bool> {
    let mut cut = None;
    for c in pair(binding, original).0 {
        let Some((at, SourceCell::Generation(actual))) =
            selected.table_cell::<SourceCell>(c.key(selected.generation).map_err(err)?)?
        else {
            return Ok(false);
        };
        if *actual != c || cut.is_some_and(|old| old != at) || at > revision {
            return Ok(false);
        }
        cut = Some(at);
    }
    Ok(!selected.exhausted && cut.is_some())
}

/// The export planner contributes the original SELECT set and one ALTER on the
/// Dataset itself. A lease for only the first of several holds is not sufficient.
pub(in crate::source) fn selects_originals(row: &Row, artifact: &str, permissions: &[gen::Access]) -> bool {
    if !row.holds.iter().any(|h| h.lance.as_ref().is_some_and(|l| l.co_located)) {
        return true;
    }
    let Some(digest) = training::history::dataset_key_digest(&row.id) else { return false };
    if artifact.strip_prefix("training-dataset/") != Some(digest.as_str()) {
        return false;
    }
    let mut target = false;
    let mut sources = std::collections::BTreeSet::new();
    for permission in permissions {
        match permission.privilege.as_str() {
            "ALTER" if permission.catalog == row.id.catalog && permission.schema == row.id.schema
                && permission.table == row.id.dataset => target = true,
            "SELECT" => {
                sources.insert((permission.catalog.as_str(), permission.schema.as_str(), permission.table.as_str()));
            }
            _ => return false,
        }
    }
    target && sources.len() == row.holds.len() && row.holds.iter().all(|hold| {
        let mut parts = hold.source.split('.');
        let (Some(c), Some(s), Some(t), None) = (parts.next(), parts.next(), parts.next(), parts.next())
        else { return false };
        hold.phase == 3 && sources.contains(&(c, s, t))
    })
}

/// The revision-bound reverse index and actual primary must agree; a name prefix is not ownership.
pub(in crate::source) fn owned_export(selected:&mut Selected<'_, '_>,input:&gen::Submission)->io::Result<Option<(u64,Row)>> {
    let k=Selection::Job(input.tenant.clone(),input.job.clone()).key(selected.generation).map_err(err)?;
    let Some((revision,cell))=selected.table_cell::<SourceCell>(k)? else{return Ok(None);};
    let SourceCell::TrainingDataset(index)=cell else{return Err(err("wrong Dataset reverse index"));};
    let Cell::Job(id,job)=index.as_ref() else{return Err(err("wrong Dataset job selector"));};
    let Some((at,row))=lookup(selected,id)? else{
        if selected.exhausted { return Ok(None); }
        return Err(err("dangling Dataset export"));
    };
    if at!=revision || row.id!=*id || id.tenant!=input.tenant || job!=&input.job
        || row.control.job!=input.job || row.principal!=input.principal || !row.revision_indexes().contains(&index) {
        return Err(err("foreign Dataset export index"));
    }
    Ok(Some((at,row)))
}
pub(in crate::source) fn can_fail_unissued(selected:&mut Selected<'_, '_>,input:&gen::Submission,now:InstantValue)->io::Result<bool>{
    if input.execution_kind!="EXPORT" || input.artifact_type!="TABULAR_EXPORT" || !input.artifact.starts_with("training-dataset/") {
        return Ok(false);
    }
    let Some((_,row))=owned_export(selected,input)? else{return Ok(false)};
    Ok(row.control.stage==2 && !row.intent.is_empty() && row.expires>now && row.holds.iter().all(|h| h.phase==3)
        && selects_originals(&row, &input.artifact, &input.permissions)
        && reader_authorized(selected,&row,now)? && !selected.exhausted)
}

/// Recheck the original Dataset at the Raft decision that authorizes a Worker lease / issue / completion.
/// The former planner's positive read, or a different Dataset's pin, never authorizes dispatch.
pub(in crate::source) fn export_dispatch(
    selected: &mut Selected<'_, '_>,
    input: &gen::Submission,
    now: InstantValue,
    until: InstantValue,
) -> io::Result<bool> {
    if input.execution_kind != "EXPORT"
        || input.artifact_type != "TABULAR_EXPORT"
        || !input.artifact.starts_with("training-dataset/")
    {
        return Ok(true);
    }
    let Some((revision, row)) = owned_export(selected,input)? else {
        // Independent Generation jobs never acquire a Dataset hold by sharing an artifact prefix.
        return Ok(!selected.exhausted);
    };
    if !row
        .holds
        .iter()
        .any(|h| h.lance.is_some() || h.iceberg.as_ref().is_some_and(|i| !i.targets.is_empty()))
    {
        return Ok(true);
    }
    if input.principal != row.principal
        || row.control.stage != 2
        || row.control.job != input.job
        || row.intent.is_empty()
        || row.expires <= now
        || until > row.expires
        || row.holds.iter().any(|h| h.phase != 3)
        || !selects_originals(&row, &input.artifact, &input.permissions)
        || !reader_authorized(selected, &row, now)?
    {
        return Ok(false);
    }
    for h in &row.holds {
        if let Some(source) = &h.iceberg {
            for target in &source.targets {
                let Some((binding, original)) = live(selected, &row, h, target)? else {
                    return Ok(false);
                };
                if !held_pair(selected, &binding, &original, revision)? {
                    return Ok(false);
                }
            }
        }
    }
    Ok(!selected.exhausted)
}

pub(in crate::source) fn read(
    selected: &mut Selected<'_, '_>,
    s: &dataset::Selection,
    certificate: [u8; 32],
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<gen::Observation>> {
    if certificate != s.certificate
        || selected
            .coordinator_owner_purpose(
                s.certificate,
                s.enrollment,
                &s.coordinator,
                &s.incarnation,
                route,
                now,
                CoordinatorPurpose::NewQuery,
            )?
            .is_none()
    {
        return Ok(None);
    }
    let Some((revision, row)) = lookup(selected, &s.dataset)? else {
        return Ok(None);
    };
    if revision != s.revision
        || row.principal != s.principal
        || row.expires <= now
        || row.control.stage >= 4
        || row.intent.is_empty()
        || meta_common::digest::sha256(&row.intent) != s.intent
        || row.holds.iter().any(|h| h.phase != 3)
    {
        return Ok(None);
    }
    if !reader_authorized(selected, &row, now)? {
        return Ok(None);
    }
    let Some(h) = row
        .holds
        .iter()
        .find(|h| h.source == s.source && h.identity == s.identity)
    else {
        return Ok(None);
    };
    let Some((b, original)) = live(selected, &row, h, &s.target)? else {
        return Ok(None);
    };
    if !held_pair(selected, &b, &original, revision)? {
        return Ok(None);
    }
    let Some(bytes) = crate::source::generation::original(selected, &b.tenant, &b.job)? else {
        return Ok(None);
    };
    if meta_common::digest::sha256(&bytes) != b.digest || selected.exhausted {
        return Ok(None);
    }
    if let Some(rank) = s.rank {
        return reader::native_receipt(selected, &b, &bytes, rank);
    }
    Ok(Some(gen::Observation {
        original: Some(bytes),
        dataset_publication: Some(original.canonical().map_err(err)?),
        ..Default::default()
    }))
}

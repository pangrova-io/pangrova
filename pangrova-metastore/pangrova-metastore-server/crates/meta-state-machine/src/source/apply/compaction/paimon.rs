// SPDX-License-Identifier: Apache-2.0
//! One prepared SDK proposal, verified against the drained original inventory.
//! Only the terminal command can move the visible pointer.
use super::*;
use meta_protocol::{
    managed::format::{ManagedFormat, ManagedFormatIdentity, NativeMembershipDigest},
    object::{ImmutableObjectRef, ObjectProvider},
    source::{
        compaction::{
            objects::{Ledger, Phase},
            paimon::{part_key, Evidence, Intent as Command, Record},
        },
        maintenance::Terminal,
        paimon::publication as model,
    },
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

fn collect(row: &Ledger, outputs: &mut BTreeMap<[u8; 32], ImmutableObjectRef>) -> Option<()> {
    let (scheme, path) = row.root.split_once("://")?;
    let (bucket, _) = path.split_once('/')?;
    let prefix = format!("{scheme}://{bucket}/");
    let provider = match scheme {
        "s3" => ObjectProvider::S3,
        "oss" => ObjectProvider::Oss,
        _ => return None,
    };
    for slot in &row.slots {
        if slot.state != 3 || outputs.len() >= model::MAX_MEMBERS {
            return None;
        }
        let key = slot.uri.strip_prefix(&prefix)?;
        let object = ImmutableObjectRef {
            provider,
            scope_sha256: row.scope,
            object_key: key.into(),
            version_id: slot.version.clone()?,
            size_bytes: slot.bytes as i64,
            content_sha256: slot.digest,
        };
        if outputs
            .insert(model::slot_id(row.scope, key), object)
            .is_some()
        {
            return None;
        }
    }
    Some(())
}

fn ledger(value: SourceCell) -> Option<Cell> {
    match value {
        SourceCell::CompactionPage(v) => Some(*v),
        _ => None,
    }
}

/// Shared by apply and snapshot. Reconstruct the complete membership using
/// only previously committed versions and this run's verified output slots.
pub(in crate::source) fn closure(
    g: u64,
    identity: &ManagedFormatIdentity,
    parent: &Ledger,
    record: &Record,
    mut load: impl FnMut(Vec<u8>) -> io::Result<Option<SourceCell>>,
) -> io::Result<Option<Vec<Record>>> {
    let Evidence::Seal(commit) = &record.value else {
        return Ok(None);
    };
    let Some(scope) = super::super::paimon_publication::physical(identity, parent.scope) else {
        return Ok(None);
    };
    if parent.id != record.id
        || parent.fingerprint != record.fingerprint
        || parent.input.snapshot_id != record.parent_snapshot
        || parent.group.is_some()
        || record.id.table != identity.table_uuid
        || record.parent_snapshot != commit.parent_snapshot
    {
        return Ok(None);
    }
    let Some(previous) =
        load(model::version_key(g, &record.id.table, record.parent_snapshot).map_err(err)?)?
    else {
        return Ok(None);
    };
    let previous = model::version(&previous).map_err(err)?;
    if previous.pointer.reference != commit.parent
        || previous.commit.request_sha256 != parent.input.head_sha256
        || previous.pointer.snapshot != record.parent_snapshot
        || previous.pointer.uuid != record.id.table
    {
        return Ok(None);
    }
    let domain = b"paimon-2.1.1-catalog-request-v1";
    let mut digest = Sha256::new();
    digest.update((domain.len() as u32).to_be_bytes());
    digest.update(domain);
    let mut remaining = commit.request_size as usize;
    for n in 1..=remaining.div_ceil(model::CHUNK) {
        let Some(cell) = load(part_key(g, &record.id, n as u32).map_err(err)?)? else {
            return Ok(None);
        };
        let Some(part) = model::maintenance(&cell) else {
            return Ok(None);
        };
        let Evidence::Chunk(index, bytes) = &part.value else {
            return Ok(None);
        };
        if *index != n as u32
            || bytes.len() != remaining.min(model::CHUNK)
            || part.id != record.id
            || part.parent_snapshot != record.parent_snapshot
            || part.fingerprint != record.fingerprint
        {
            return Ok(None);
        }
        digest.update(bytes);
        remaining -= bytes.len()
    }
    if <[u8; 32]>::from(digest.finalize()) != commit.request_sha256 {
        return Ok(None);
    }
    let mut outputs = BTreeMap::new();
    let mut id = record.id.clone();
    loop {
        let Some(Cell::Page { value, .. }) = load(id.key(g, None).map_err(err)?)?.and_then(ledger)
        else {
            return Ok(None);
        };
        if value.id != id || value.settled.is_none() || value.attempts.is_empty() {
            return Ok(None);
        }
        for (i, attempt) in value.attempts.iter().enumerate() {
            let number = id.ordinal + i as u64;
            let Some(Cell::Objects(row, _)) =
                load(id.objects_key(g, Some(number)).map_err(err)?)?.and_then(ledger)
            else {
                return Ok(None);
            };
            if !matches!(row.phase, Phase::Sealed(_))
                || !row.same_parent(parent)
                || row.id != id
                || !row
                    .group
                    .as_ref()
                    .is_some_and(|group| group.attempt == *attempt && group.number == number)
            {
                return Ok(None);
            }
            if collect(&row, &mut outputs).is_none() {
                return Ok(None);
            }
        }
        let Some(next) = value.continuation() else {
            break;
        };
        if next.id.ordinal <= id.ordinal {
            return Ok(None);
        }
        id = next.id;
    }
    let required = outputs
        .keys()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    if collect(parent, &mut outputs).is_none() {
        return Ok(None);
    }
    let inherited = previous.commit.slots.iter().copied().collect::<std::collections::BTreeSet<_>>();
    let mut digest = NativeMembershipDigest::new(&scope, ManagedFormat::Paimon).map_err(err)?;
    let mut fresh = Vec::new();
    for slot in &commit.slots {
        let object = if let Some(object) = outputs.remove(slot) {
            if inherited.contains(slot) {
                return Ok(None);
            }
            fresh.push(Record {
                value: Evidence::Object(object.clone()),
                id: record.id.clone(),
                fingerprint: record.fingerprint,
                parent_snapshot: record.parent_snapshot,
            });
            object
        } else {
            if !inherited.contains(slot) {
                return Ok(None);
            }
            let Some(cell) = load(model::slot_key(g, slot).map_err(err)?)? else {
                return Ok(None);
            };
            let Some(o) = model::object(&cell, &record.id.table) else {
                return Ok(None);
            };
            o.clone()
        };
        if model::slot_id(object.scope_sha256, &object.object_key) != *slot {
            return Ok(None);
        }
        let Ok(uri) = scope.object_uri(&object, i64::MAX as u64) else {
            return Ok(None);
        };
        if digest
            .observe(
                &uri,
                None,
                &meta_common::hex::encode_lower(&object.scope_sha256),
                &uri,
                &object.version_id,
                object.size_bytes as u64,
                object.content_sha256,
            )
            .is_err()
        {
            return Ok(None);
        }
    }
    if required.iter().any(|k| outputs.contains_key(k))
        || fresh.is_empty()
        || Some(digest.finish(commit.slots.len() as u64).map_err(err)?.0) != commit.membership
    {
        return Ok(None);
    }
    Ok(Some(fresh))
}

pub(in crate::source) fn stage_totals(g:u64,first:&meta_protocol::source::compaction::PageId,
        mut load:impl FnMut(Vec<u8>)->io::Result<Option<Cell>>)->io::Result<Option<(u64,u64)>>{
    use meta_protocol::source::compaction::stage_counts;
    let mut id=first.clone();let(mut input,mut output)=(0u64,0u64);
    loop{
        let Some(Cell::Page{value,..})=load(id.key(g,None).map_err(err)?)? else{return Ok(None);};
        if value.id!=id || value.attempts.is_empty() || value.settled.is_none(){return Ok(None);}
        for (i,attempt) in value.attempts.iter().enumerate(){
            let group=id.ordinal+i as u64;
            let Some(Cell::Counts(m))=load(stage_counts::key(g,&id,group).map_err(err)?)? else{return Ok(None);};
            let Some(Cell::Stage(stage))=load(id.key(g,Some(group)).map_err(err)?)? else{return Ok(None);};
            if !m.binds(&stage)||m.id!=id||m.group!=group||m.attempt!=*attempt||m.inventory!=value.inventories[i]{return Ok(None);}
            input=input.checked_add(u64::from(m.input)).ok_or_else(||err("Paimon input count overflow"))?;
            output=output.checked_add(u64::from(m.output)).ok_or_else(||err("Paimon output count overflow"))?;
        }
        let Some(next)=value.continuation()else{break;};if next.id.ordinal<=id.ordinal{return Ok(None);}id=next.id;
    }
    Ok((input>0 && output>0).then_some((input,output)))
}

mod retirement;
impl Transition<'_> {
    pub(super) fn paimon_compaction(
        &mut self,
        selected: &mut Selected<'_, '_>,
        owner: &DdlExecutionOwner,
        command: &Command,
        first: &Page,
    ) -> Result<Vec<Change>, PlanError> {
        let record = &command.record;
        let g = selected.generation;
        let revision = self.applied.index;
        let mut changes = Vec::new();
        if matches!(record.value,Evidence::Abandon){return self.abandon_paimon(selected,owner,command,first);}
        let run = selected.open_compaction(&record.id)?.ok_or_else(conflict)?;
        let Some(Cell::Objects(mut parent, admitted)) =
            selected.compaction_cell(record.id.objects_key(g, None).map_err(err)?)?
        else {
            return Err(conflict());
        };
        if parent.id != record.id
            || parent.group.is_some()
            || parent.fingerprint != record.fingerprint
            || parent.input.snapshot_id != record.parent_snapshot
            || first.id != record.id
            || first.settled.is_none()
            || first.attempts.is_empty() != matches!(record.value, Evidence::Skip)
        {
            return Err(conflict());
        }
        let current = objects::authorize_paimon(selected, &parent)?;
        let mut details = run.details.clone();
        let hex = meta_common::hex::encode_lower;
        details.insert(
            "paimon_compaction_fingerprint".into(),
            hex(&record.fingerprint),
        );
        let mut after = run.before.clone();
        if let Some(claim) = command.claim {
            details.insert("paimon_successor_epoch".into(), claim.epoch.to_string());
        }
        match &record.value {
            Evidence::Chunk(..) | Evidence::Seal(_) => {
                if parent.phase != Phase::Writing
                    || parent.slots.iter().any(|s| s.state != 3)
                    || selected.source(record.key(g).map_err(err)?)?.is_some()
                {
                    return Err(conflict());
                }
                if let Evidence::Seal(commit) = &record.value {
                    if commit.parent != current.current_reference() {
                        return Err(conflict());
                    }
                    let fresh =
                        closure(g, &current.declaration.identity(), &parent, record, |key| {
                            selected.source(key)
                        })?
                        .ok_or_else(conflict)?;
                    for object in fresh {
                        if selected.source(object.key(g).map_err(err)?)?.is_some() {
                            return Err(conflict());
                        }
                        changes.push(put(g, revision, Cell::Paimon(Box::new(object)))?);
                    }
                    parent.phase = Phase::Sealed(record.digest().map_err(err)?);
                    changes.push(put(g, revision, Cell::Objects(parent, admitted))?);
                }
                changes.push(put(g, revision, Cell::Paimon(Box::new(record.clone())))?);
                return Ok(changes);
            }
            Evidence::Publish(digest) => {
                let Some(Cell::Paimon(seal)) =
                    selected.compaction_cell(part_key(g, &record.id, 0).map_err(err)?)?
                else {
                    return Err(conflict());
                };
                if seal.id != record.id
                    || seal.fingerprint != record.fingerprint
                    || seal.parent_snapshot != record.parent_snapshot
                    || seal.digest().map_err(err)? != *digest
                    || parent.phase != Phase::Sealed(*digest)
                {
                    return Err(conflict());
                }
                let Evidence::Seal(commit) = seal.value else {
                    return Err(conflict());
                };
                if commit.parent != current.current_reference() {
                    return Err(conflict());
                }
                let (inputs,outputs)=stage_totals(g,&record.id,|key|selected.compaction_cell(key))?.ok_or_else(conflict)?;
                details.insert("compaction_publication_metrics_version".into(),"1".into());
                details.insert("compaction_publication_input_files".into(),inputs.to_string());
                details.insert("compaction_publication_output_files".into(),outputs.to_string());
                let membership = hex(&commit.membership.ok_or_else(conflict)?);
                let request = hex(&commit.request_sha256);
                let count = commit.slots.len().to_string();
                let (domain, reference) = self
                    .format_domain
                    .issue_paimon_reference()
                    .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
                let accepted = Record {
                    value: Evidence::Accepted(commit, reference),
                    ..record.clone()
                };
                if selected.source(accepted.key(g).map_err(err)?)?.is_some() {
                    return Err(conflict());
                }
                let row = SourceCell::CompactionPage(Box::new(Cell::Paimon(Box::new(accepted))));
                let pointer = model::version(&row).map_err(err)?.pointer;
                self.format_domain = domain;
                after = format!(
                    "paimon-publication-v1:{}:{}:{request}:{membership}:{count}",
                    uuid(&reference.0),
                    hex(&record.fingerprint)
                );
                details.insert("paimon_reference".into(), uuid(&reference.0));
                details.insert("paimon_snapshot_id".into(), pointer.snapshot.to_string());
                details.insert("paimon_request_sha256".into(), request);
                details.insert("paimon_membership_sha256".into(), membership);
                details.insert("paimon_members".into(), count);
                changes.extend(source_rows(
                    g,
                    revision,
                    vec![row, SourceCell::PaimonPointer(pointer)],
                )?);
            }
            Evidence::Skip if parent.phase == Phase::Admitted && parent.slots.is_empty() => {}
            _ => return Err(conflict()),
        }
        let now = self.cmd.observed_at;
        let time = now
            .epoch_second
            .checked_mul(1_000_000)
            .and_then(|t| t.checked_add(i64::from(now.nano / 1000)))
            .ok_or_else(conflict)?;
        let terminal = Terminal {
            state: if matches!(record.value, Evidence::Skip) {
                3
            } else {
                1
            },
            time,
            after,
            details,
        };
        let cells = super::super::maintenance::finish(selected, run, &terminal, false)?;
        changes.extend(source_rows(
            g,
            revision,
            cells
                .into_iter()
                .map(|c| SourceCell::TableMaintenance(Box::new(c)))
                .collect(),
        )?);
        Ok(changes)
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Reopen exactly the sealed DATA slots in the original settled pages. The
//! retention bitmap addresses the sorted previous membership, not provider order.
use super::*;
use meta_protocol::source::compaction::objects;
use std::collections::BTreeSet;

pub(in crate::source) fn object(
    s: &SourceIdentity,
    slot: &objects::Slot,
) -> io::Result<ImmutableObjectRef> {
    let relative = slot
        .uri
        .strip_prefix(&s.dataset_uri)
        .and_then(|r| r.strip_prefix('/'))
        .ok_or_else(|| err("Lance output escaped the original root"))?;
    let result = ImmutableObjectRef {
        provider: s.provider(),
        scope_sha256: s.exact_storage_scope_sha256,
        object_key: s.source_object_key(relative).map_err(err)?,
        version_id: slot
            .version
            .clone()
            .ok_or_else(|| err("Lance output has no version"))?,
        size_bytes: slot.bytes as i64,
        content_sha256: slot.digest,
    };
    result.validate(i64::MAX as u64).map_err(err)?;
    Ok(result)
}

pub(in crate::source) fn outputs(
    g: u64,
    root: &Ledger,
    src: &SourceIdentity,
    mut read: impl FnMut(Vec<u8>) -> io::Result<Option<Cell>>,
) -> io::Result<Option<(u64, Vec<ImmutableObjectRef>)>> {
    let mut id = root.id.clone();
    let mut data = Vec::new();
    let mut previous = None;
    let mut groups = 0;
    loop {
        let Some(Cell::Page {
            value,
            previous: prior,
            ..
        }) = read(id.key(g, None).map_err(err)?)?
        else {
            return Ok(None);
        };
        if value.plan != root.fingerprint
            || value.id != id
            || value.attempts.is_empty()
            || prior != previous
            || value.settled.is_none()
        {
            return Ok(None);
        }
        for (offset, attempt) in value.attempts.iter().enumerate() {
            let group = id.ordinal + offset as u64;
            let Some(Cell::Stage(stage)) = read(id.key(g, Some(group)).map_err(err)?)? else {
                return Ok(None);
            };
            let Some(Cell::Objects(row, _)) = read(id.objects_key(g, Some(group)).map_err(err)?)?
            else {
                return Ok(None);
            };
            if !stage.matches(&value)
                || stage.attempt != *attempt
                || !row.same_parent(root)
                || row.id != id
                || !matches!(row.phase, Phase::LanceSealed(_))
                || !row
                    .group
                    .as_ref()
                    .is_some_and(|g| g.attempt == *attempt && g.number == group)
            {
                return Ok(None);
            }
            for slot in row.slots.iter().filter(|v| v.kind == 1) {
                if data.len() >= 256 {
                    return Ok(None);
                }
                data.push(object(src, slot)?);
            }
            groups += 1;
        }
        let Some(next) = value.continuation() else {
            break;
        };
        if next.id.ordinal <= id.ordinal {
            return Ok(None);
        }
        previous = Some(id.ordinal);
        id = next.id;
    }
    Ok(Some((groups, data)))
}

pub(in crate::source) fn combine(
    previous: &[ImmutableObjectRef],
    retained: &[u8],
    mut data: Vec<ImmutableObjectRef>,
) -> Option<Vec<ImmutableObjectRef>> {
    let mut before: Vec<_> = previous.iter().collect();
    before.sort_unstable_by_key(|v| &v.object_key);
    let mut keys = BTreeSet::new();
    if data.is_empty()
        || before.is_empty()
        || before.len() > 256
        || retained.last() == Some(&0)
        || data.len()
            + retained
                .iter()
                .map(|byte| byte.count_ones() as usize)
                .sum::<usize>()
            > 256
        || retained.len() > before.len().div_ceil(8)
        || before.len() % 8 != 0
            && retained
                .get(before.len() / 8)
                .is_some_and(|v| v >> (before.len() % 8) != 0)
        || before
            .iter()
            .copied()
            .chain(data.iter())
            .any(|v| !keys.insert(v.object_key.clone()))
    {
        return None;
    }
    for (i, v) in before.into_iter().enumerate() {
        if retained
            .get(i / 8)
            .is_some_and(|bits| bits & (1 << (i % 8)) != 0)
        {
            data.push(v.clone());
        }
    }
    data.sort_unstable_by(|a, b| a.object_key.cmp(&b.object_key));
    Some(data)
}

pub(in crate::source) fn digest(
    src: &SourceIdentity,
    files: &[ImmutableObjectRef],
) -> io::Result<Hash> {
    let mut d = Sha256::new();
    frames(
        &mut d,
        &[
            "pangrova-catalog-object-members-v1",
            &encode_lower(&src.exact_storage_scope_sha256),
            &src.dataset_uri,
        ],
    );
    let base = src.source_object_key("data").map_err(err)?;
    for f in files {
        let Some(suffix) = f
            .object_key
            .strip_prefix(&base)
            .filter(|v| v.starts_with('/'))
        else {
            return Err(err("Lance file not under the original DATA prefix"));
        };
        if f.provider != src.provider() || f.scope_sha256 != src.exact_storage_scope_sha256 {
            return Err(err("foreign Lance scope"));
        }
        frames(
            &mut d,
            &[&format!("{}/data{suffix}", src.dataset_uri), &f.version_id],
        );
        d.update(f.size_bytes.to_be_bytes());
        d.update(f.content_sha256);
    }
    Ok(d.finalize().into())
}
pub(in crate::source) fn members(
    s: &mut Selected<'_, '_>,
    projection: &Published,
    previous: &[ImmutableObjectRef],
) -> io::Result<Option<Vec<ImmutableObjectRef>>> {
    let g = s.generation;
    let Some(Cell::Objects(root, _)) =
        s.compaction_cell(projection.id.objects_key(g, None).map_err(err)?)?
    else {
        return Ok(None);
    };
    if !matches!(root.phase, Phase::LanceSealed(_))
        || root.input.head_sha256 != projection.parent
        || root.id != projection.id
        || root.input.snapshot_id + 1 != projection.head.version
    {
        return Ok(None);
    }
    let src = &projection.head.source;
    let Some((groups, added)) = outputs(g, &root, src, |k| s.compaction_cell(k))? else {
        return Ok(None);
    };
    let Some(data) = combine(previous, &projection.retained, added) else {
        return Ok(None);
    };
    Ok((!s.exhausted
        && groups == projection.groups
        && data.len() as u64 == projection.members
        && digest(src, &data)? == projection.membership)
        .then_some(data))
}

pub(super) fn adopt(
    s: &mut Selected<'_, '_>,
    mut root: Box<Ledger>,
    at: InstantValue,
    mut head: SourceHead,
    a: &lance::Adoption,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let g = s.generation;
    let id = &root.id;
    let execution = uuid(&id.run);
    let parent = head.ordinary.as_ref().ok_or_else(conflict)?.fingerprint;
    let next = head.version.checked_add(1).ok_or_else(conflict)?;
    let next_revision = head.head_revision.checked_add(1).ok_or_else(conflict)?;
    if next > 256
        || a.after != format!("{}:{next}:{next_revision}", head.source.table_id)
        || s.source(ordinary::publication_key(g, &execution).map_err(err)?)?
            .is_some()
        || s.source(
            meta_protocol::source::lance::official_btree::claim::Ledger::lookup_key(
                g, id.table, &execution,
            )
            .map_err(err)?,
        )?
        .is_some()
        || s.source(ordinary::version_key(g, id.table, next).map_err(err)?)?
            .is_some()
        || s.compaction_cell(lance::published_key(g, id.table, &execution).map_err(err)?)?
            .is_some()
    {
        return Err(conflict());
    }
    let previous = lance_ordinary_slot::accepted_members(s, &head, None)?.ok_or_else(conflict)?;
    let (groups, data) =
        outputs(g, &root, &head.source, |k| s.compaction_cell(k))?.ok_or_else(conflict)?;
    let count = data.len() as u64;
    let files = combine(&previous, &a.closure.retained, data).ok_or_else(conflict)?;
    if count != a.outputs
        || previous.len() as u64 + count - files.len() as u64 != a.inputs
        || digest(&head.source, &files)? != a.closure.membership
        || s.exhausted
    {
        return Err(conflict());
    }
    let [tx, manifest] = root.slots.as_slice() else {
        return Err(conflict());
    };
    if manifest.uri
        != format!(
            "{}/_pangrova/prepared/{}.manifest",
            root.root,
            encode_lower(&a.intent)
        )
    {
        return Err(conflict());
    }
    head.ordinary = Some(Box::new(OrdinaryRoot {
        execution: execution.clone(),
        fingerprint: a.intent,
        payload_sha256: a.payload,
        transaction: object(&head.source, tx)?,
        manifest: object(&head.source, manifest)?,
    }));
    head.version = next;
    head.head_revision = next_revision;
    root.phase = Phase::LanceSealed(root.seal_digest().map_err(err)?);
    let version = ordinary::Version {
        table: id.table,
        version: next,
        execution,
    };
    let projection = Published {
        id: id.clone(),
        parent,
        head: head.clone(),
        groups,
        members: files.len() as u64,
        membership: a.closure.membership,
        retained: a.closure.retained.clone(),
    };
    let mut changes = source_rows(
        g,
        revision,
        vec![SourceCell::Head(head), SourceCell::LanceVersion(version)],
    )?;
    changes.push(put(
        g,
        revision,
        Cell::LancePublished(Box::new(projection)),
    )?);
    changes.push(put(g, revision, Cell::Objects(root, at))?);
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::object::ObjectProvider;

    fn file(key: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: [4; 32],
            object_key: key.into(),
            version_id: "version".into(),
            size_bytes: 100,
            content_sha256: [5; 32],
        }
    }

    #[test]
    fn retained_lance_slots_address_original_sorted_data_and_reject_aliases() {
        let before = [file("d/z"), file("d/a"), file("d/j")];
        let fresh = vec![file("d/m"), file("d/b")];
        let files = combine(&before, &[0b101], fresh.clone()).unwrap();
        assert_eq!(files, [file("d/a"), file("d/b"), file("d/m"), file("d/z")]);
        assert_eq!(
            combine(&before, &[], fresh.clone()).unwrap(),
            [file("d/b"), file("d/m")]
        );
        assert!(combine(&before, &[0b1000], fresh.clone()).is_none());
        assert!(combine(&before, &[0], fresh).is_none());
        assert!(combine(&before, &[], vec![file("d/a")]).is_none());
        assert!(combine(&before, &[], vec![file("d/q"), file("d/q")]).is_none());
    }

    #[test]
    fn retained_and_generated_files_share_one_accepted_lance_roster_limit() {
        let before: Vec<_> = (0..256).map(|n| file(&format!("d/{n:03}"))).collect();
        let mut all = [255; 32];
        assert!(combine(&before, &all, vec![file("d/new")]).is_none());
        all[31] = 127;
        let files = combine(&before, &all, vec![file("d/new")]).unwrap();
        assert_eq!(files.len(), 256);
        assert!(!files.contains(&file("d/255")));
    }
}

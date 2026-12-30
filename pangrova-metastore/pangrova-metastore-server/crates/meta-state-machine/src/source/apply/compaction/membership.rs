// SPDX-License-Identifier: Apache-2.0
//! Reproduce the SDK's selected digest from committed declarations. A caller
//! supplies the list of selected paths, never a path's version or byte count.
use super::*;
use meta_protocol::{
    object::ImmutableObjectRef,
    source::{
        acl::{AclCell, AclIdentity, IcebergReadMember, IcebergReadPolicy, IcebergReadRole},
        compaction::{
            membership::{digest, Closure},
            objects::{Candidate, Ledger, Slot},
        },
    },
};
use std::collections::BTreeMap;

fn exact(
    prefix: &str,
    slot: &Slot,
    original: &ImmutableObjectRef,
) -> Result<ImmutableObjectRef, PlanError> {
    if slot.state != 3 {
        return Err(conflict());
    }
    Ok(ImmutableObjectRef {
        provider: original.provider,
        scope_sha256: original.scope_sha256,
        object_key: slot
            .uri
            .strip_prefix(prefix)
            .ok_or_else(conflict)?
            .to_owned(),
        version_id: slot.version.clone().ok_or_else(conflict)?,
        size_bytes: slot.bytes as i64,
        content_sha256: slot.digest,
    })
}

pub(super) fn publication(
    selected: &mut Selected<'_, '_>,
    parent: &Ledger,
    result: &Candidate,
    first: &Page,
    mut policy: IcebergReadPolicy,
) -> Result<Cell, PlanError> {
    let g = selected.generation;
    let input = &parent.input;
    let Some(AclCell::IcebergRead(grant)) = selected.acl(AclIdentity::IcebergRead(
        input.tenant.clone(),
        first.id.table,
        input.principal.clone(),
    ))?
    else {
        return Err(PlanError::Denied);
    };
    let original_policy = digest(&grant).map_err(err)?;
    let prefix = policy
        .metadata_location
        .strip_suffix(&policy.metadata.object_key)
        .ok_or_else(conflict)?
        .to_string();
    let mut admitted = BTreeMap::new();
    for member in &policy.members {
        if member.role != IcebergReadRole::ManifestList {
            admitted.insert(
                format!("{}{}", prefix, member.revision.object_key),
                member.clone(),
            );
        }
    }
    let mut metadata = None;
    for slot in &parent.slots {
        let revision = exact(&prefix, slot, &policy.metadata)?;
        if slot.uri == result.metadata {
            metadata = Some(revision);
            continue;
        }
        let role = if slot.uri == result.manifest_list {
            IcebergReadRole::ManifestList
        } else {
            IcebergReadRole::Manifest
        };
        if admitted
            .insert(slot.uri.clone(), IcebergReadMember { role, revision })
            .is_some()
        {
            return Err(conflict());
        }
    }
    let mut page = first.clone();
    loop {
        if page.settled.is_none() {
            return Err(conflict());
        }
        for (index, attempt) in page.attempts.iter().enumerate() {
            let number = page.id.ordinal + index as u64;
            let key = page.id.objects_key(g, Some(number)).map_err(err)?;
            let Some(Cell::Objects(stage, _)) = selected.compaction_cell(key)? else {
                return Err(conflict());
            };
            let group = stage.group.as_ref().ok_or_else(conflict)?;
            if !stage.same_parent(parent)
                || stage.id != page.id
                || group.attempt != *attempt
                || group.number != number
            {
                return Err(conflict());
            }
            let expected = format!(
                "{}/_pangrova/maintenance/{}.iceberg",
                parent.root,
                uuid(attempt)
            );
            let mut found = false;
            for slot in &stage.slots {
                let revision = exact(&prefix, slot, &policy.metadata)?;
                if slot.uri == expected {
                    found = true;
                    continue;
                }
                if result.selected.binary_search(&slot.uri).is_err()
                    || admitted
                        .insert(
                            slot.uri.clone(),
                            IcebergReadMember {
                                role: IcebergReadRole::Data,
                                revision,
                            },
                        )
                        .is_some()
                {
                    return Err(conflict());
                }
            }
            if !found || stage.slots.len() <= 1 {
                return Err(conflict());
            }
        }
        let Some(next) = page.continuation() else {
            break;
        };
        let Some(Cell::Page { value, .. }) =
            selected.compaction_cell(next.id.key(g, None).map_err(err)?)?
        else {
            return Err(conflict());
        };
        if !next.matches(&value) {
            return Err(conflict());
        }
        page = value;
    }
    policy.metadata = metadata.ok_or_else(conflict)?;
    policy.metadata_location = result.metadata.clone();
    policy.snapshot_id = result.snapshot;
    policy.head_revision = policy.head_revision.checked_add(1).ok_or_else(conflict)?;
    policy.members = result
        .selected
        .iter()
        .filter(|uri| *uri != &result.metadata)
        .map(|uri| admitted.remove(uri).ok_or_else(conflict))
        .collect::<Result<_, _>>()?;
    let proof = Closure {
        page: first.id.clone(),
        original_policy,
        projection: Box::new(policy),
        membership: result.membership,
    };
    if !proof.preserves(&grant).map_err(err)?
        || proof.commitment().map_err(err)? != result.membership
    {
        return Err(conflict());
    }
    let key = proof.key(g).map_err(err)?;
    if selected.compaction_cell(key)?.is_some() {
        return Err(conflict());
    }
    Ok(Cell::Published(Box::new(proof)))
}

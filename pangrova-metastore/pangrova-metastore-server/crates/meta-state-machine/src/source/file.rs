//! Deterministic FILE/Stage namespace and immutable storage-profile plans.
//! Only the existing source-publication transaction owns these bounded cells;
//! no provider I/O, credentials or per-object facts are recorded here.
use super::{err, Selected};
mod directory;
mod identity;
pub(super) mod registry;
use meta_protocol::{
    command::InstantValue,
    source::file::{
        external_locations_overlap, file_space_id, file_space_key, file_space_name_key,
        managed_root, require_canonical_location, storage_profile_current_key,
        storage_profile_incarnation, storage_profile_key, FileSpaceAction, FileSpaceIntent,
        FileSpaceMutation, FileSpaceNameIndex, FileSpaceState, FileSpaceType, StorageProfileAction,
        StorageProfileCurrentIndex, StorageProfileIntent, StorageProfileState,
    },
    source::publication::{SourceAuthorityRejection, SourceCell, SourceIntent, SourceOutcome},
};
use registry::{by_name, current_profile, scan};
use std::io;

pub(super) struct FileRegistryPlan {
    pub cells: Vec<SourceCell>,
    pub deletes: Vec<Vec<u8>>,
    pub outcome: SourceOutcome,
}

fn require_location_available(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    location: &str,
    excluded: Option<[u8; 16]>,
) -> io::Result<Result<(), SourceAuthorityRejection>> {
    let mut overlap = false;
    let scanned = scan(selected.view, generation, selected.previous, |cell| {
        let SourceCell::FileSpace(state) = cell else {
            return Ok(());
        };
        if state.external
            && Some(state.id) != excluded
            && external_locations_overlap(location, &state.location)
        {
            overlap = true;
        }
        Ok(())
    })?;
    if overlap {
        return Ok(Err(SourceAuthorityRejection::Conflict));
    }
    Ok(scanned)
}

fn plan_file_space(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    operation_id: &[u8],
    now: InstantValue,
    action: &FileSpaceAction,
) -> io::Result<Result<FileRegistryPlan, SourceAuthorityRejection>> {
    match action {
        FileSpaceAction::Create {
            space_type,
            catalog,
            schema,
            name,
            external,
            storage_profile,
            location,
            directory_enabled,
            comment,
            owner,
            if_not_exists,
        } => {
            if let Some(existing) =
                by_name(generation, *space_type, catalog, schema, name, |key| {
                    selected.source(key)
                })?
            {
                if *if_not_exists {
                    return Ok(Ok(FileRegistryPlan {
                        cells: Vec::new(),
                        deletes: Vec::new(),
                        outcome: SourceOutcome::FileSpace {
                            action: action.tag(),
                            space: Some(Box::new(existing)),
                            changed: false,
                        },
                    }));
                }
                return Ok(Err(SourceAuthorityRejection::Conflict));
            }
            let id = file_space_id(operation_id);
            let state_key = file_space_key(generation, &id).map_err(err)?;
            if selected.get(state_key)?.is_some() {
                return Err(err(
                    "derived file space identity collides with existing state",
                ));
            }
            if *external {
                if require_canonical_location(location).is_err() {
                    return Ok(Err(SourceAuthorityRejection::PermissionDenied));
                }
                if let Err(rejection) =
                    require_location_available(selected, generation, location, None)?
                {
                    return Ok(Err(rejection));
                }
            }
            let state = FileSpaceState {
                id,
                space_type: *space_type,
                catalog: catalog.clone(),
                schema: schema.clone(),
                name: name.clone(),
                external: *external,
                storage_profile: storage_profile.clone(),
                location: location.clone(),
                managed_root: if *external {
                    String::new()
                } else {
                    managed_root(*space_type, &id)
                },
                directory_enabled: *directory_enabled,
                comment: comment.clone(),
                owner: owner.clone(),
                created_at: now,
                updated_at: now,
            };
            if state.validate().is_err() {
                return Ok(Err(SourceAuthorityRejection::PermissionDenied));
            }
            let name_key =
                file_space_name_key(generation, *space_type, catalog, schema, name).map_err(err)?;
            if selected.get(name_key)?.is_some() {
                return Ok(Err(SourceAuthorityRejection::Conflict));
            }
            let index = FileSpaceNameIndex {
                space_type: *space_type,
                catalog: catalog.clone(),
                schema: schema.clone(),
                name: name.clone(),
                file_space_id: id,
            };
            let mut cells = identity::assign(selected, index, true)?;
            cells.push(SourceCell::FileSpace(Box::new(state.clone())));
            Ok(Ok(FileRegistryPlan {
                cells,
                deletes: Vec::new(),
                outcome: SourceOutcome::FileSpace {
                    action: action.tag(),
                    space: Some(Box::new(state)),
                    changed: true,
                },
            }))
        }
        FileSpaceAction::Alter {
            space_type,
            catalog,
            schema,
            name,
            mutation,
        } => {
            let Some(mut current) =
                by_name(generation, *space_type, catalog, schema, name, |key| {
                    selected.source(key)
                })?
            else {
                return Ok(Err(SourceAuthorityRejection::Conflict));
            };
            match mutation {
                FileSpaceMutation::SetStorageProfile(profile) => {
                    if *space_type == FileSpaceType::Volume
                        && current.external
                        && profile.trim().is_empty()
                    {
                        return Ok(Err(SourceAuthorityRejection::Conflict));
                    }
                    current.storage_profile = profile.clone();
                }
                FileSpaceMutation::SetLocation(location) => {
                    if !current.external {
                        return Ok(Err(SourceAuthorityRejection::PermissionDenied));
                    }
                    current.location = location.clone();
                    if let Err(rejection) = require_location_available(
                        selected,
                        generation,
                        &current.location,
                        Some(current.id),
                    )? {
                        return Ok(Err(rejection));
                    }
                }
                FileSpaceMutation::SetDirectoryEnabled(enabled) => {
                    if current.space_type != FileSpaceType::Stage {
                        return Ok(Err(SourceAuthorityRejection::PermissionDenied));
                    }
                    current.directory_enabled = *enabled;
                }
                FileSpaceMutation::SetComment(comment) => current.comment = comment.clone(),
                FileSpaceMutation::SetOwner(owner) => current.owner = owner.clone(),
            }
            current.updated_at = now;
            if current.validate().is_err() {
                return Ok(Err(SourceAuthorityRejection::PermissionDenied));
            }
            let state_key = file_space_key(generation, &current.id).map_err(err)?;
            if selected.get(state_key)?.is_none() {
                return Err(err("altered file space lacks selected state preimage"));
            }
            Ok(Ok(FileRegistryPlan {
                cells: vec![SourceCell::FileSpace(Box::new(current.clone()))],
                deletes: if current.space_type == FileSpaceType::Stage
                    && matches!(
                        mutation,
                        FileSpaceMutation::SetLocation(_)
                            | FileSpaceMutation::SetStorageProfile(_)
                            | FileSpaceMutation::SetDirectoryEnabled(false)
                    ) {
                    directory::remove(selected, &current.id)?
                } else {
                    Vec::new()
                },
                outcome: SourceOutcome::FileSpace {
                    action: action.tag(),
                    space: Some(Box::new(current)),
                    changed: true,
                },
            }))
        }
        FileSpaceAction::Rename {
            space_type,
            catalog,
            schema,
            name,
            new_name,
        } => {
            let Some(mut current) =
                by_name(generation, *space_type, catalog, schema, name, |key| {
                    selected.source(key)
                })?
            else {
                return Ok(Err(SourceAuthorityRejection::Conflict));
            };
            let old_name_key =
                file_space_name_key(generation, *space_type, catalog, schema, name).map_err(err)?;
            let new_name_key =
                file_space_name_key(generation, *space_type, catalog, schema, new_name)
                    .map_err(err)?;
            if selected.source(new_name_key.clone())?.is_some() {
                return Ok(Err(SourceAuthorityRejection::Conflict));
            }
            current.name = new_name.clone();
            current.updated_at = now;
            if current.validate().is_err() {
                return Ok(Err(SourceAuthorityRejection::PermissionDenied));
            }
            let state_key = file_space_key(generation, &current.id).map_err(err)?;
            if selected.get(state_key)?.is_none()
                || selected.get(old_name_key.clone())?.is_none()
                || selected.get(new_name_key.clone())?.is_some()
            {
                return Err(err("renamed file space lacks exact selected preimages"));
            }
            let index = FileSpaceNameIndex {
                space_type: *space_type,
                catalog: catalog.clone(),
                schema: schema.clone(),
                name: new_name.clone(),
                file_space_id: current.id,
            };
            identity::live(selected, &current)?;
            let mut cells = identity::assign(selected, index, false)?;
            cells.push(SourceCell::FileSpace(Box::new(current.clone())));
            Ok(Ok(FileRegistryPlan {
                cells,
                deletes: vec![old_name_key],
                outcome: SourceOutcome::FileSpace {
                    action: action.tag(),
                    space: Some(Box::new(current)),
                    changed: true,
                },
            }))
        }
        FileSpaceAction::Drop {
            space_type,
            catalog,
            schema,
            name,
            if_exists,
        } => {
            let Some(current) = by_name(generation, *space_type, catalog, schema, name, |key| {
                selected.source(key)
            })?
            else {
                if *if_exists {
                    return Ok(Ok(FileRegistryPlan {
                        cells: Vec::new(),
                        deletes: Vec::new(),
                        outcome: SourceOutcome::FileSpace {
                            action: action.tag(),
                            space: None,
                            changed: false,
                        },
                    }));
                }
                return Ok(Err(SourceAuthorityRejection::Conflict));
            };
            let name_key =
                file_space_name_key(generation, *space_type, catalog, schema, name).map_err(err)?;
            let state_key = file_space_key(generation, &current.id).map_err(err)?;
            if selected.get(state_key.clone())?.is_none()
                || selected.get(name_key.clone())?.is_none()
            {
                return Err(err("dropped file space lacks selected preimages"));
            }
            let mut deletes = vec![state_key, name_key];
            if current.space_type == FileSpaceType::Stage {
                deletes.extend(directory::remove(selected, &current.id)?);
            }
            Ok(Ok(FileRegistryPlan {
                cells: vec![identity::retire(selected, &current)?],
                deletes,
                outcome: SourceOutcome::FileSpace {
                    action: action.tag(),
                    space: Some(Box::new(current)),
                    changed: true,
                },
            }))
        }
    }
}

fn plan_storage_profile(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    operation_id: &[u8],
    action: &StorageProfileAction,
) -> io::Result<Result<FileRegistryPlan, SourceAuthorityRejection>> {
    match action {
        StorageProfileAction::CreateIfAbsent(definition) => {
            if definition.validate().is_err() {
                return Ok(Err(SourceAuthorityRejection::PermissionDenied));
            }
            let current_key =
                storage_profile_current_key(generation, &definition.name).map_err(err)?;
            if let Some(state) =
                current_profile(generation, &definition.name, |key| selected.source(key))?
            {
                return Ok(Ok(FileRegistryPlan {
                    cells: Vec::new(),
                    deletes: Vec::new(),
                    outcome: SourceOutcome::StorageProfile {
                        action: action.tag(),
                        profile: Some(Box::new(state)),
                        changed: false,
                    },
                }));
            }
            let incarnation_id = storage_profile_incarnation(operation_id);
            let revision = 1u64;
            let state = StorageProfileState {
                definition: definition.clone(),
                incarnation_id,
                revision,
            };
            if state.validate().is_err() {
                return Ok(Err(SourceAuthorityRejection::PermissionDenied));
            }
            let state_key =
                storage_profile_key(generation, &definition.name, &incarnation_id, revision)
                    .map_err(err)?;
            if selected.get(state_key)?.is_some() {
                return Err(err(
                    "derived storage profile incarnation collides with existing revision",
                ));
            }
            let index = StorageProfileCurrentIndex {
                name: definition.name.clone(),
                incarnation_id,
                revision,
            };
            if selected.get(current_key)?.is_some() {
                return Err(err("storage profile current key absent preimage mismatch"));
            }
            Ok(Ok(FileRegistryPlan {
                cells: vec![
                    SourceCell::StorageProfile(Box::new(state.clone())),
                    SourceCell::StorageProfileCurrent(Box::new(index)),
                ],
                deletes: Vec::new(),
                outcome: SourceOutcome::StorageProfile {
                    action: action.tag(),
                    profile: Some(Box::new(state)),
                    changed: true,
                },
            }))
        }
        StorageProfileAction::Unregister { name } => {
            let current_key = storage_profile_current_key(generation, name).map_err(err)?;
            let Some(state) = current_profile(generation, name, |key| selected.source(key))? else {
                return Ok(Ok(FileRegistryPlan {
                    cells: Vec::new(),
                    deletes: Vec::new(),
                    outcome: SourceOutcome::StorageProfile {
                        action: action.tag(),
                        profile: None,
                        changed: false,
                    },
                }));
            };
            if selected.get(current_key.clone())?.is_none() {
                return Err(err("storage profile unregister lacks selected preimage"));
            }
            Ok(Ok(FileRegistryPlan {
                cells: Vec::new(),
                deletes: vec![current_key],
                outcome: SourceOutcome::StorageProfile {
                    action: action.tag(),
                    profile: Some(Box::new(state)),
                    changed: true,
                },
            }))
        }
    }
}

pub(super) fn plan_new(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    operation_id: &[u8],
    now: InstantValue,
    intent: &SourceIntent,
) -> io::Result<Result<FileRegistryPlan, SourceAuthorityRejection>> {
    match intent {
        SourceIntent::FileSpace(i) => {
            let FileSpaceIntent { action, .. } = &**i;
            plan_file_space(selected, generation, operation_id, now, action)
        }
        SourceIntent::DeclareSnapshot(i) => {
            use meta_protocol::source::file::declaration::SnapshotRegistration;
            let declared = Box::new(SnapshotRegistration {
                snapshot: i.snapshot.clone(),
                registered_at: now,
            });
            let key = declared.key(generation).map_err(err)?;
            let (cells, saved) = match selected.source(key)? {
                None => (
                    vec![SourceCell::SnapshotRegistration(declared.clone())],
                    declared,
                ),
                Some(SourceCell::SnapshotRegistration(saved))
                    if saved.snapshot == declared.snapshot =>
                {
                    (Vec::new(), saved)
                }
                Some(SourceCell::SnapshotRegistration(_)) => {
                    return Ok(Err(SourceAuthorityRejection::Conflict))
                }
                Some(_) => return Err(err("snapshot key has wrong cell kind")),
            };
            Ok(Ok(FileRegistryPlan {
                outcome: SourceOutcome::SnapshotRegistration(saved, !cells.is_empty()),
                cells,
                deletes: Vec::new(),
            }))
        }
        SourceIntent::StorageProfile(i) => {
            let StorageProfileIntent { action, .. } = &**i;
            plan_storage_profile(selected, generation, operation_id, action)
        }
        _ => Err(err(
            "non file-registry intent entered file registry planner",
        )),
    }
}

fn producer(selected: &mut Selected<'_, '_>, tenant: &str, principal: &str) -> io::Result<bool> {
    use crate::source::read::{membership_lookup, MembershipLookup};
    use meta_protocol::source::acl::{AclCell, AclIdentity};
    Ok(
        matches!(membership_lookup(selected, principal)?, MembershipLookup::Unique(m)
        if m.tenant == tenant && matches!(m.role.as_str(), "OWNER" | "ADMIN"))
            && matches!(selected.acl(AclIdentity::Tenant(tenant.to_owned()))?, Some(AclCell::Tenant(t)) if t.active),
    )
}

pub(super) fn require_authority(
    selected: &mut Selected<'_, '_>,
    route: &meta_protocol::command::MetaScopeRoute,
    clock: InstantValue,
    intent: &SourceIntent,
) -> io::Result<Option<InstantValue>> {
    let (certificate, revision, coordinator_id, incarnation) = match intent {
        SourceIntent::FileSpace(i) => (
            i.coordinator_certificate_sha256,
            i.coordinator_enrollment_revision,
            i.coordinator_id.as_str(),
            i.coordinator_incarnation.as_str(),
        ),
        SourceIntent::DeclareSnapshot(i)
            if !producer(selected, &i.snapshot.tenant, &i.principal)? =>
        {
            return Ok(None)
        }
        SourceIntent::DeclareSnapshot(i) => (
            i.coordinator_certificate_sha256,
            i.coordinator_enrollment_revision,
            i.coordinator_id.as_str(),
            i.coordinator_incarnation.as_str(),
        ),
        SourceIntent::StorageProfile(i) => (
            i.coordinator_certificate_sha256,
            i.coordinator_enrollment_revision,
            i.coordinator_id.as_str(),
            i.coordinator_incarnation.as_str(),
        ),
        _ => {
            return Err(err(
                "non file-registry intent entered file registry authority",
            ))
        }
    };
    selected.coordinator_owner_purpose(
        certificate,
        revision,
        coordinator_id,
        incarnation,
        route,
        clock,
        meta_protocol::coordinator::CoordinatorPurpose::NewQuery,
    )
}

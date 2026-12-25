//! Deterministic FILE/Stage namespace and immutable storage-profile plans.
//! Only the existing source-publication transaction owns these bounded cells;
//! no provider I/O, credentials or per-object facts are recorded here.
use super::{err, Selected};
use meta_protocol::{
    command_model::InstantValue,
    source_file_model::{
        external_locations_overlap, file_space_id, file_space_key, file_space_name_key,
        file_registry_prefix, managed_root, require_canonical_location, storage_profile_incarnation,
        storage_profile_current_key, storage_profile_key, FileSpaceAction, FileSpaceIntent,
        FileSpaceMutation, FileSpaceNameIndex, FileSpaceState, FileSpaceType, StorageProfileAction,
        StorageProfileCurrentIndex, StorageProfileIntent, StorageProfileState,
        MAX_FILE_REGISTRY_READ_BYTES, MAX_FILE_REGISTRY_READ_RECORDS,
    },
    source_publication_model::{
        SourceAuthorityRejection, SourceCell, SourceIntent, SourceOutcome,
    },
};
use meta_storage::{ScanStart, StateFamily};
use std::io;

pub(super) struct FileSpacePlan {
    pub cells: Vec<SourceCell>,
    pub deletes: Vec<Vec<u8>>,
    pub outcome: SourceOutcome,
}

pub(super) struct StorageProfilePlan {
    pub cells: Vec<SourceCell>,
    pub deletes: Vec<Vec<u8>>,
    pub outcome: SourceOutcome,
}

pub(super) enum PlannedIntent {
    FileSpace(FileSpacePlan),
    StorageProfile(StorageProfilePlan),
}

fn read_by_name(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    space_type: FileSpaceType,
    catalog: &str,
    schema: &str,
    name: &str,
) -> io::Result<Option<FileSpaceState>> {
    let name_key =
        file_space_name_key(generation, space_type, catalog, schema, name).map_err(err)?;
    let Some(cell) = selected.source(name_key)? else {
        return Ok(None);
    };
    let SourceCell::FileSpaceName(index) = cell else {
        return Err(err("file space name index wrong kind"));
    };
    if index.space_type != space_type
        || index.catalog != catalog
        || index.schema != schema
        || index.name != name
    {
        return Err(err("file space name index identity mismatch"));
    }
    let state_key = file_space_key(generation, &index.file_space_id).map_err(err)?;
    let Some(cell) = selected.source(state_key)? else {
        return Err(err("file space name index lacks canonical state"));
    };
    let SourceCell::FileSpace(state) = cell else {
        return Err(err("file space state key changed kind"));
    };
    if state.id != index.file_space_id
        || state.space_type != index.space_type
        || state.catalog != index.catalog
        || state.schema != index.schema
        || state.name != index.name
    {
        return Err(err("file space state differs from its name index"));
    }
    Ok(Some(*state))
}

fn scan_file_spaces(
    selected: &Selected<'_, '_>,
    generation: u64,
    mut visit: impl FnMut(&FileSpaceState) -> io::Result<()>,
) -> io::Result<Result<(), SourceAuthorityRejection>> {
    let prefix = file_registry_prefix(generation).map_err(err)?;
    let mut cursor = selected
        .view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&prefix), None)
        .map_err(err)?;
    let (mut records, mut bytes) = (0usize, 0usize);
    loop {
        let page = match cursor.next_page(MAX_FILE_REGISTRY_READ_RECORDS, MAX_FILE_REGISTRY_READ_BYTES)
        {
            Ok(page) => page,
            Err(failure) => return Err(err(failure)),
        };
        for record in &page.records {
            if !record.key.starts_with(&prefix) {
                return Ok(Ok(()));
            }
            records = records.saturating_add(1);
            bytes = bytes
                .saturating_add(record.key.len())
                .saturating_add(record.value.len());
            if records > MAX_FILE_REGISTRY_READ_RECORDS * 8
                || bytes > MAX_FILE_REGISTRY_READ_BYTES * 2
            {
                return Ok(Err(SourceAuthorityRejection::Capacity));
            }
            let (revision, cell) = SourceCell::decode(&record.value).map_err(err)?;
            if revision == 0 || revision > selected.previous {
                return Err(err("file registry scan revision outside selected boundary"));
            }
            if cell.key(generation).map_err(err)? != record.key {
                return Err(err("file registry scan key/body mismatch"));
            }
            if let SourceCell::FileSpace(state) = cell {
                visit(&state)?;
            }
        }
        if !page.has_more {
            return Ok(Ok(()));
        }
    }
}

fn require_location_available(
    selected: &mut Selected<'_, '_>,
    generation: u64,
    location: &str,
    excluded: Option<[u8; 16]>,
) -> io::Result<Result<(), SourceAuthorityRejection>> {
    let mut overlap = false;
    let scanned = scan_file_spaces(selected, generation, |state| {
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
) -> io::Result<Result<FileSpacePlan, SourceAuthorityRejection>> {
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
                read_by_name(selected, generation, *space_type, catalog, schema, name)?
            {
                if *if_not_exists {
                    return Ok(Ok(FileSpacePlan {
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
                return Err(err("derived file space identity collides with existing state"));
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
            Ok(Ok(FileSpacePlan {
                cells: vec![
                    SourceCell::FileSpace(Box::new(state.clone())),
                    SourceCell::FileSpaceName(Box::new(index)),
                ],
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
                read_by_name(selected, generation, *space_type, catalog, schema, name)?
            else {
                return Ok(Err(SourceAuthorityRejection::Conflict));
            };
            match mutation {
                FileSpaceMutation::SetStorageProfile(profile) => {
                    if *space_type == FileSpaceType::Volume && current.external && profile.trim().is_empty() {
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
            Ok(Ok(FileSpacePlan {
                cells: vec![SourceCell::FileSpace(Box::new(current.clone()))],
                deletes: Vec::new(),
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
                read_by_name(selected, generation, *space_type, catalog, schema, name)?
            else {
                return Ok(Err(SourceAuthorityRejection::Conflict));
            };
            let old_name_key =
                file_space_name_key(generation, *space_type, catalog, schema, name).map_err(err)?;
            let new_name_key = file_space_name_key(generation, *space_type, catalog, schema, new_name)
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
            Ok(Ok(FileSpacePlan {
                cells: vec![
                    SourceCell::FileSpace(Box::new(current.clone())),
                    SourceCell::FileSpaceName(Box::new(index)),
                ],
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
            let Some(current) =
                read_by_name(selected, generation, *space_type, catalog, schema, name)?
            else {
                if *if_exists {
                    return Ok(Ok(FileSpacePlan {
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
            Ok(Ok(FileSpacePlan {
                cells: Vec::new(),
                deletes: vec![state_key, name_key],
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
) -> io::Result<Result<StorageProfilePlan, SourceAuthorityRejection>> {
    match action {
        StorageProfileAction::CreateIfAbsent(definition) => {
            if definition.validate().is_err() {
                return Ok(Err(SourceAuthorityRejection::PermissionDenied));
            }
            let current_key =
                storage_profile_current_key(generation, &definition.name).map_err(err)?;
            if let Some(current) = selected.source(current_key.clone())? {
                let SourceCell::StorageProfileCurrent(index) = current else {
                    return Err(err("storage profile current key changed kind"));
                };
                let state_key = storage_profile_key(
                    generation,
                    &index.name,
                    &index.incarnation_id,
                    index.revision,
                )
                .map_err(err)?;
                let Some(SourceCell::StorageProfile(state)) = selected.source(state_key)? else {
                    return Err(err("storage profile current index lacks exact revision"));
                };
                if state.definition.name != definition.name
                    || state.incarnation_id != index.incarnation_id
                    || state.revision != index.revision
                {
                    return Err(err("storage profile current index/revision mismatch"));
                }
                return Ok(Ok(StorageProfilePlan {
                    cells: Vec::new(),
                    deletes: Vec::new(),
                    outcome: SourceOutcome::StorageProfile {
                        action: action.tag(),
                        profile: Some(Box::new(*state)),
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
            let state_key = storage_profile_key(generation, &definition.name, &incarnation_id, revision)
                .map_err(err)?;
            if selected.get(state_key)?.is_some() {
                return Err(err("derived storage profile incarnation collides with existing revision"));
            }
            let index = StorageProfileCurrentIndex {
                name: definition.name.clone(),
                incarnation_id,
                revision,
            };
            if selected.get(current_key)?.is_some() {
                return Err(err("storage profile current key absent preimage mismatch"));
            }
            Ok(Ok(StorageProfilePlan {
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
            let Some(current) = selected.source(current_key.clone())? else {
                return Ok(Ok(StorageProfilePlan {
                    cells: Vec::new(),
                    deletes: Vec::new(),
                    outcome: SourceOutcome::StorageProfile {
                        action: action.tag(),
                        profile: None,
                        changed: false,
                    },
                }));
            };
            let SourceCell::StorageProfileCurrent(index) = current else {
                return Err(err("storage profile current key changed kind"));
            };
            let state_key =
                storage_profile_key(generation, &index.name, &index.incarnation_id, index.revision)
                    .map_err(err)?;
            let Some(SourceCell::StorageProfile(state)) = selected.source(state_key)? else {
                return Err(err("storage profile current index lacks exact revision"));
            };
            if state.definition.name != *name
                || state.incarnation_id != index.incarnation_id
                || state.revision != index.revision
            {
                return Err(err("storage profile unregister mismatch"));
            }
            if selected.get(current_key.clone())?.is_none() {
                return Err(err("storage profile unregister lacks selected preimage"));
            }
            Ok(Ok(StorageProfilePlan {
                cells: Vec::new(),
                deletes: vec![current_key],
                outcome: SourceOutcome::StorageProfile {
                    action: action.tag(),
                    profile: Some(Box::new(*state)),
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
) -> io::Result<Result<PlannedIntent, SourceAuthorityRejection>> {
    match intent {
        SourceIntent::FileSpace(i) => {
            let FileSpaceIntent { action, .. } = &**i;
            Ok(plan_file_space(selected, generation, operation_id, now, action)?
                .map(PlannedIntent::FileSpace))
        }
        SourceIntent::StorageProfile(i) => {
            let StorageProfileIntent { action, .. } = &**i;
            Ok(plan_storage_profile(selected, generation, operation_id, action)?
                .map(PlannedIntent::StorageProfile))
        }
        _ => Err(err("non file-registry intent entered file registry planner")),
    }
}

pub(super) fn require_authority(
    selected: &mut Selected<'_, '_>,
    route: &meta_protocol::command_model::MetaScopeRoute,
    clock: InstantValue,
    intent: &SourceIntent,
) -> io::Result<bool> {
    let (certificate, revision, coordinator_id, incarnation) = match intent {
        SourceIntent::FileSpace(i) => (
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
        _ => return Err(err("non file-registry intent entered file registry authority")),
    };
    selected.coordinator_owner(
        certificate,
        revision,
        coordinator_id,
        incarnation,
        route,
        clock,
    )
}

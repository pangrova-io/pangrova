//! Bounded pinned reads of the authoritative FILE/Stage namespace and
//! immutable storage-profile registry. Only an authenticated current
//! Coordinator actor may read through the existing selected source route.
use super::{
    current_anchor_read::with_verified_view,
    source_authority_read::select_actor,
    ReadFailure, TrustedReadClock, read_deadline::ReadDeadline,
};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    root_directory_model::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    source_file_model::{
        file_registry_prefix, file_space_key, file_space_name_key, storage_profile_current_key,
        storage_profile_key, FileRegistryObservation, FileRegistryQuery, FileSpaceState,
        StorageProfileCurrentIndex, StorageProfileState, MAX_FILE_REGISTRY_READ_BYTES,
        MAX_FILE_REGISTRY_READ_RECORDS,
    },
    source_publication_model::SourceCell,
    storage_model::PersistedLogId,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::{collections::BTreeMap, io, sync::Arc};
type ActualRaft = openraft::Raft<crate::codec::MetaConfig, super::StateMachine>;
#[derive(Clone, Debug)]
pub struct SelectedFileRegistryObservation {
    pub route: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub observation: FileRegistryObservation,
}
type Inner = super::apply_core::Inner;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn read_cell(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    key: &[u8],
) -> io::Result<Option<SourceCell>> {
    let Some(raw) = view.read(Family::State, key).map_err(err)? else {
        return Ok(None);
    };
    let (revision, cell) = match SourceCell::decode(&raw) {
        Ok(value) => value,
        Err(_) => return inner.corrupt("file registry cell is not canonical"),
    };
    if revision == 0 || revision > applied {
        return inner.corrupt("file registry cell revision outside applied boundary");
    }
    if cell.key(generation).map_err(err)? != key {
        return inner.corrupt("file registry cell key/body mismatch");
    }
    Ok(Some(cell))
}

fn scan_cells(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
) -> io::Result<Vec<SourceCell>> {
    let prefix = file_registry_prefix(generation).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::State, ScanStart::Inclusive(&prefix), None)
        .map_err(err)?;
    let (mut records, mut bytes, mut cells) = (0usize, 0usize, Vec::new());
    loop {
        let page = cursor
            .next_page(MAX_FILE_REGISTRY_READ_RECORDS, MAX_FILE_REGISTRY_READ_BYTES)
            .map_err(err)?;
        for record in &page.records {
            if !record.key.starts_with(&prefix) {
                return Ok(cells);
            }
            records = records.saturating_add(1);
            bytes = bytes
                .saturating_add(record.key.len())
                .saturating_add(record.value.len());
            if records > MAX_FILE_REGISTRY_READ_RECORDS * 8
                || bytes > MAX_FILE_REGISTRY_READ_BYTES * 2
            {
                return Err(err("file registry list exceeds bounded read capacity"));
            }
            let (revision, cell) = match SourceCell::decode(&record.value) {
                Ok(value) => value,
                Err(_) => return inner.corrupt("file registry list cell is not canonical"),
            };
            if revision == 0 || revision > applied {
                return inner.corrupt("file registry list revision outside applied boundary");
            }
            if cell.key(generation).map_err(err)? != record.key {
                return inner.corrupt("file registry list key/body mismatch");
            }
            cells.push(cell);
        }
        if !page.has_more {
            return Ok(cells);
        }
    }
}

fn file_space_by_id(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    id: &[u8; 16],
) -> io::Result<Option<FileSpaceState>> {
    let key = file_space_key(generation, id).map_err(err)?;
    let Some(cell) = read_cell(inner, view, generation, applied, &key)? else {
        return Ok(None);
    };
    let SourceCell::FileSpace(state) = cell else {
        return inner.corrupt("file space key changed cell kind");
    };
    let name_key = file_space_name_key(
        generation,
        state.space_type,
        &state.catalog,
        &state.schema,
        &state.name,
    )
    .map_err(err)?;
    let Some(cell) = read_cell(inner, view, generation, applied, &name_key)? else {
        return inner.corrupt("file space state lacks canonical name index");
    };
    let SourceCell::FileSpaceName(index) = cell else {
        return inner.corrupt("file space name key changed cell kind");
    };
    if index.file_space_id != state.id
        || index.space_type != state.space_type
        || index.catalog != state.catalog
        || index.schema != state.schema
        || index.name != state.name
    {
        return inner.corrupt("file space state/name index mismatch");
    }
    Ok(Some(*state))
}

fn file_space_by_name(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    space_type: meta_protocol::source_file_model::FileSpaceType,
    catalog: &str,
    schema: &str,
    name: &str,
) -> io::Result<Option<FileSpaceState>> {
    let key = file_space_name_key(generation, space_type, catalog, schema, name).map_err(err)?;
    let Some(cell) = read_cell(inner, view, generation, applied, &key)? else {
        return Ok(None);
    };
    let SourceCell::FileSpaceName(index) = cell else {
        return inner.corrupt("file space name key changed cell kind");
    };
    if index.space_type != space_type
        || index.catalog != catalog
        || index.schema != schema
        || index.name != name
    {
        return inner.corrupt("file space name index identity mismatch");
    }
    let Some(state) = file_space_by_id(inner, view, generation, applied, &index.file_space_id)?
    else {
        return inner.corrupt("file space name index lacks canonical state");
    };
    if state.name != name
        || state.space_type != space_type
        || state.catalog != catalog
        || state.schema != schema
    {
        return inner.corrupt("file space state/name index identity mismatch");
    }
    Ok(Some(state))
}

fn list_file_spaces(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    space_type: meta_protocol::source_file_model::FileSpaceType,
    catalog: Option<&str>,
    schema: Option<&str>,
) -> io::Result<Vec<FileSpaceState>> {
    let cells = scan_cells(inner, view, generation, applied)?;
    let mut states = BTreeMap::<[u8; 16], FileSpaceState>::new();
    let mut index = BTreeMap::<[u8; 16], SourceCell>::new();
    for cell in cells {
        match cell {
            SourceCell::FileSpace(state) => {
                if state.validate().is_err() {
                    return inner.corrupt("file space state is not canonical");
                }
                if states.insert(state.id, *state).is_some() {
                    return inner.corrupt("duplicate file space state identity");
                }
            }
            SourceCell::FileSpaceName(name) => {
                index.insert(name.file_space_id, SourceCell::FileSpaceName(name));
            }
            _ => {}
        }
    }
    if states.len() != index.len() {
        return inner.corrupt("file space name index roster differs from states");
    }
    let mut result = Vec::new();
    for (id, state) in states {
        let Some(SourceCell::FileSpaceName(name)) = index.remove(&id) else {
            return inner.corrupt("file space state lacks matching name index");
        };
        if name.file_space_id != state.id
            || name.space_type != state.space_type
            || name.catalog != state.catalog
            || name.schema != state.schema
            || name.name != state.name
        {
            return inner.corrupt("file space state/name index mismatch");
        }
        if state.space_type != space_type
            || catalog.is_some_and(|expected| state.catalog != expected)
            || schema.is_some_and(|expected| state.schema != expected)
        {
            continue;
        }
        result.push(state);
    }
    if !index.is_empty() {
        return inner.corrupt("orphan file space name index");
    }
    result.sort_by(|left, right| {
        (&left.catalog, &left.schema, &left.name)
            .cmp(&(&right.catalog, &right.schema, &right.name))
    });
    Ok(result)
}

fn storage_profile_revision(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    name: &str,
    incarnation_id: &[u8; 16],
    revision: u64,
) -> io::Result<Option<StorageProfileState>> {
    let key = storage_profile_key(generation, name, incarnation_id, revision).map_err(err)?;
    let Some(cell) = read_cell(inner, view, generation, applied, &key)? else {
        return Ok(None);
    };
    let SourceCell::StorageProfile(state) = cell else {
        return inner.corrupt("storage profile revision key changed kind");
    };
    if state.definition.name != name
        || state.incarnation_id != *incarnation_id
        || state.revision != revision
    {
        return inner.corrupt("storage profile revision identity mismatch");
    }
    Ok(Some(*state))
}

fn storage_profile_current(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    name: &str,
) -> io::Result<Option<StorageProfileState>> {
    let key = storage_profile_current_key(generation, name).map_err(err)?;
    let Some(cell) = read_cell(inner, view, generation, applied, &key)? else {
        return Ok(None);
    };
    let SourceCell::StorageProfileCurrent(index) = cell else {
        return inner.corrupt("storage profile current key changed kind");
    };
    if index.name != name {
        return inner.corrupt("storage profile current index name mismatch");
    }
    let Some(state) = storage_profile_revision(
        inner,
        view,
        generation,
        applied,
        &index.name,
        &index.incarnation_id,
        index.revision,
    )?
    else {
        return inner.corrupt("storage profile current index lacks exact revision");
    };
    Ok(Some(state))
}

fn list_storage_profiles(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
) -> io::Result<Vec<StorageProfileState>> {
    let cells = scan_cells(inner, view, generation, applied)?;
    let mut revisions = BTreeMap::<Vec<u8>, StorageProfileState>::new();
    let mut current = BTreeMap::<String, StorageProfileCurrentIndex>::new();
    for cell in cells {
        match cell {
            SourceCell::StorageProfile(state) => {
                if state.validate().is_err() {
                    return inner.corrupt("storage profile state is not canonical");
                }
                let key = storage_profile_key(
                    generation,
                    &state.definition.name,
                    &state.incarnation_id,
                    state.revision,
                )
                .map_err(err)?;
                revisions.insert(key, *state);
            }
            SourceCell::StorageProfileCurrent(index) => {
                if index.validate().is_err() {
                    return inner.corrupt("storage profile current index is not canonical");
                }
                if current.insert(index.name.clone(), *index).is_some() {
                    return inner.corrupt("duplicate storage profile current index");
                }
            }
            _ => {}
        }
    }
    let mut result = Vec::with_capacity(current.len());
    for (name, index) in current {
        let key = storage_profile_key(generation, &name, &index.incarnation_id, index.revision)
            .map_err(err)?;
        let Some(state) = revisions.get(&key) else {
            return inner.corrupt("storage profile current index lacks exact revision");
        };
        if state.definition.name != name
            || state.incarnation_id != index.incarnation_id
            || state.revision != index.revision
        {
            return inner.corrupt("storage profile current index/revision mismatch");
        }
        result.push(state.clone());
    }
    result.sort_by(|left, right| left.definition.name.cmp(&right.definition.name));
    Ok(result)
}

fn execute(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    query: &FileRegistryQuery,
) -> io::Result<FileRegistryObservation> {
    match query {
        FileRegistryQuery::FileSpaceById { file_space_id } => {
            Ok(FileRegistryObservation::FileSpace(file_space_by_id(
                inner,
                view,
                generation,
                applied,
                file_space_id,
            )?))
        }
        FileRegistryQuery::FileSpaceByName {
            space_type,
            catalog,
            schema,
            name,
        } => Ok(FileRegistryObservation::FileSpace(file_space_by_name(
            inner, view, generation, applied, *space_type, catalog, schema, name,
        )?)),
        FileRegistryQuery::ListFileSpaces {
            space_type,
            catalog,
            schema,
        } => Ok(FileRegistryObservation::FileSpaces(list_file_spaces(
            inner,
            view,
            generation,
            applied,
            *space_type,
            catalog.as_deref(),
            schema.as_deref(),
        )?)),
        FileRegistryQuery::StorageProfileCurrent { name } => Ok(
            FileRegistryObservation::StorageProfile(storage_profile_current(
                inner, view, generation, applied, name,
            )?),
        ),
        FileRegistryQuery::StorageProfileRevision {
            name,
            incarnation_id,
            revision,
        } => Ok(FileRegistryObservation::StorageProfile(
            storage_profile_revision(
                inner,
                view,
                generation,
                applied,
                name,
                incarnation_id,
                *revision,
            )?,
        )),
        FileRegistryQuery::ListStorageProfiles => Ok(FileRegistryObservation::StorageProfiles(
            list_storage_profiles(inner, view, generation, applied)?,
        )),
    }
}

pub(crate) async fn read_file_registry(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: FileRegistryQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedFileRegistryObservation, ReadFailure> {
    let route_for_result = route.clone();
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let (target, _, _) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                &RootActorRole::Coordinator,
                certificate,
                None,
            )? {
                Ok(value) => value,
                Err(failure) => return Ok(Err(failure)),
            };
            if target != route {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            match execute(inner, view, selected.generation, applied.index, &query) {
                Ok(observation) => Ok(Ok(observation)),
                Err(_) => Ok(Err(ReadFailure::Unavailable)),
            }
        },
    )
    .await?;
    Ok(SelectedFileRegistryObservation {
        route: route_for_result,
        applied: cut.applied,
        observed: cut.observed,
        observation: cut.value,
    })
}

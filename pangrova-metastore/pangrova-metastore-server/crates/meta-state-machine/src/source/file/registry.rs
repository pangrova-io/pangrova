//! FILE namespace and immutable storage-profile selection on one pinned view.
//! Mutation planning supplies its existing preimage collector for point reads.
use crate::source::{SOURCE_PAGE_BYTES, SOURCE_PAGE_RECORDS};
use meta_protocol::{
    source::file::{
        file_registry_prefix, file_space_key, file_space_name_key, storage_profile_current_key,
        storage_profile_key, FileRegistryObservation, FileRegistryQuery, FileSpaceNameIndex,
        FileSpaceState, FileSpaceType, StorageProfileCurrentIndex, StorageProfileState,
        MAX_FILE_REGISTRY_READ_BYTES, MAX_FILE_REGISTRY_READ_RECORDS,
    },
    source::publication::{SourceAuthorityRejection, SourceCell},
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView, ScanStart, StateFamily};
use std::{collections::BTreeMap, io};

fn error(cause: impl std::fmt::Display) -> io::Error {
    io::Error::other(cause.to_string())
}

fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn decode(generation: u64, applied: u64, key: &[u8], raw: &[u8]) -> io::Result<SourceCell> {
    let (revision, cell) =
        SourceCell::decode(raw).map_err(|_| corrupt("file registry cell is not canonical"))?;
    if revision == 0 || revision > applied {
        return Err(corrupt("file registry revision outside applied boundary"));
    }
    let expected = cell
        .key(generation)
        .map_err(|_| corrupt("invalid file registry cell key"))?;
    if expected != key {
        return Err(corrupt("file registry key/body mismatch"));
    }
    Ok(cell)
}

/// All cell kinds consume the same scan budget, including historical revisions.
pub(crate) fn scan(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    visit: impl FnMut(SourceCell) -> io::Result<()>,
) -> io::Result<Result<(), SourceAuthorityRejection>> {
    scan_prefix(
        view,
        generation,
        applied,
        file_registry_prefix(generation).map_err(error)?,
        visit,
    )
}

fn scan_prefix(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    prefix: Vec<u8>,
    mut visit: impl FnMut(SourceCell) -> io::Result<()>,
) -> io::Result<Result<(), SourceAuthorityRejection>> {
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(error)?;
    let mut cursor = view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(error)?;
    let (mut records, mut bytes) = (0usize, 0usize);
    loop {
        let page = cursor
            .next_page(SOURCE_PAGE_RECORDS, SOURCE_PAGE_BYTES)
            .map_err(error)?;
        if page.has_more && page.records.is_empty() {
            return Err(error("file registry scan made no progress"));
        }
        for record in page.records {
            if !record.key.starts_with(&prefix) {
                return Err(corrupt("file registry scan left its key prefix"));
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
            visit(decode(generation, applied, &record.key, &record.value)?)?;
        }
        if !page.has_more {
            return Ok(Ok(()));
        }
    }
}

fn require_name(state: &FileSpaceState, name: &FileSpaceNameIndex) -> io::Result<()> {
    if state.id != name.file_space_id
        || state.space_type != name.space_type
        || state.catalog != name.catalog
        || state.schema != name.schema
        || state.name != name.name
    {
        return Err(corrupt("file space state/name index mismatch"));
    }
    Ok(())
}

pub(crate) fn by_name(
    generation: u64,
    space_type: FileSpaceType,
    catalog: &str,
    schema: &str,
    name: &str,
    mut get: impl FnMut(Vec<u8>) -> io::Result<Option<SourceCell>>,
) -> io::Result<Option<FileSpaceState>> {
    let key = file_space_name_key(generation, space_type, catalog, schema, name).map_err(error)?;
    let Some(cell) = get(key)? else {
        return Ok(None);
    };
    let SourceCell::FileSpaceName(index) = cell else {
        return Err(corrupt("file space name key changed kind"));
    };
    if index.space_type != space_type
        || index.catalog != catalog
        || index.schema != schema
        || index.name != name
    {
        return Err(corrupt("file space name index identity mismatch"));
    }
    let key = file_space_key(generation, &index.file_space_id).map_err(error)?;
    let Some(SourceCell::FileSpace(state)) = get(key)? else {
        return Err(corrupt("file space name index lacks canonical state"));
    };
    require_name(&state, &index)?;
    Ok(Some(*state))
}

pub(crate) fn by_id(
    generation: u64,
    id: &[u8; 16],
    mut get: impl FnMut(Vec<u8>) -> io::Result<Option<SourceCell>>,
) -> io::Result<Option<FileSpaceState>> {
    let Some(cell) = get(file_space_key(generation, id).map_err(error)?)? else {
        return Ok(None);
    };
    let SourceCell::FileSpace(state) = cell else {
        return Err(corrupt("file space key changed kind"));
    };
    let key = file_space_name_key(
        generation,
        state.space_type,
        &state.catalog,
        &state.schema,
        &state.name,
    )
    .map_err(error)?;
    let Some(SourceCell::FileSpaceName(index)) = get(key)? else {
        return Err(corrupt("file space state lacks canonical name index"));
    };
    require_name(&state, &index)?;
    Ok(Some(*state))
}

fn list_spaces(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
    space_type: FileSpaceType,
    catalog: Option<&str>,
    schema: Option<&str>,
) -> io::Result<Vec<FileSpaceState>> {
    let mut states = BTreeMap::new();
    let mut names = BTreeMap::new();
    scan(view, generation, applied, |cell| {
        match cell {
            SourceCell::FileSpace(state) => {
                state
                    .validate()
                    .map_err(|_| corrupt("invalid file space state"))?;
                if states.insert(state.id, state).is_some() {
                    return Err(corrupt("duplicate file space identity"));
                }
            }
            SourceCell::FileSpaceName(name) => {
                if names.insert(name.file_space_id, name).is_some() {
                    return Err(corrupt("duplicate name index for one file space"));
                }
            }
            _ => {}
        }
        Ok(())
    })?
    .map_err(|_| error("file registry list exceeds bounded read capacity"))?;
    let mut result = Vec::new();
    for (id, state) in states {
        let name = names
            .remove(&id)
            .ok_or_else(|| corrupt("file space missing name index"))?;
        require_name(&state, &name)?;
        if state.space_type == space_type
            && catalog.is_none_or(|expected| expected == state.catalog)
            && schema.is_none_or(|expected| expected == state.schema)
        {
            result.push(*state);
        }
    }
    if !names.is_empty() {
        return Err(corrupt("orphan file space name index"));
    }
    result.sort_by(|a, b| (&a.catalog, &a.schema, &a.name).cmp(&(&b.catalog, &b.schema, &b.name)));
    Ok(result)
}

fn profile_revision(
    generation: u64,
    name: &str,
    incarnation_id: &[u8; 16],
    revision: u64,
    get: impl FnOnce(Vec<u8>) -> io::Result<Option<SourceCell>>,
) -> io::Result<Option<StorageProfileState>> {
    let key = storage_profile_key(generation, name, incarnation_id, revision).map_err(error)?;
    let Some(cell) = get(key)? else {
        return Ok(None);
    };
    let SourceCell::StorageProfile(state) = cell else {
        return Err(corrupt("storage profile revision key changed kind"));
    };
    if state.definition.name != name
        || state.incarnation_id != *incarnation_id
        || state.revision != revision
    {
        return Err(corrupt("storage profile revision identity mismatch"));
    }
    Ok(Some(*state))
}

pub(crate) fn current_profile(
    generation: u64,
    name: &str,
    mut get: impl FnMut(Vec<u8>) -> io::Result<Option<SourceCell>>,
) -> io::Result<Option<StorageProfileState>> {
    let key = storage_profile_current_key(generation, name).map_err(error)?;
    let Some(cell) = get(key)? else {
        return Ok(None);
    };
    let SourceCell::StorageProfileCurrent(index) = cell else {
        return Err(corrupt("storage profile current key changed kind"));
    };
    if index.name != name {
        return Err(corrupt("storage profile current index name mismatch"));
    }
    let state = profile_revision(generation, name, &index.incarnation_id, index.revision, get)?
        .ok_or_else(|| corrupt("storage profile current index lacks exact revision"))?;
    Ok(Some(state))
}

fn list_profiles(
    view: &ReadView<'_>,
    generation: u64,
    applied: u64,
) -> io::Result<Vec<StorageProfileState>> {
    let mut revisions = BTreeMap::new();
    let mut current = BTreeMap::<String, StorageProfileCurrentIndex>::new();
    scan(view, generation, applied, |cell| {
        match cell {
            SourceCell::StorageProfile(state) => {
                state
                    .validate()
                    .map_err(|_| corrupt("invalid storage profile state"))?;
                let key = storage_profile_key(
                    generation,
                    &state.definition.name,
                    &state.incarnation_id,
                    state.revision,
                )
                .map_err(error)?;
                if revisions.insert(key, state).is_some() {
                    return Err(corrupt("duplicate storage profile revision"));
                }
            }
            SourceCell::StorageProfileCurrent(index) => {
                index
                    .validate()
                    .map_err(|_| corrupt("invalid storage profile index"))?;
                if current.insert(index.name.clone(), *index).is_some() {
                    return Err(corrupt("duplicate current storage profile index"));
                }
            }
            _ => {}
        }
        Ok(())
    })?
    .map_err(|_| error("file registry list exceeds bounded read capacity"))?;
    let mut result = Vec::with_capacity(current.len());
    for (name, index) in current {
        let state = profile_revision(
            generation,
            &name,
            &index.incarnation_id,
            index.revision,
            |key| Ok(revisions.remove(&key).map(SourceCell::StorageProfile)),
        )?
        .ok_or_else(|| corrupt("storage profile current index lacks exact revision"))?;
        result.push(state);
    }
    Ok(result)
}

/// The caller owns authorization and the snapshot lifetime. InvalidData
/// identifies inconsistent persisted rows, distinct from capacity exhaustion.
pub fn read_authorized_registry(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &FileRegistryQuery,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<FileRegistryObservation>> {
    if let FileRegistryQuery::StageImport(request) = query {
        let mut selected = super::Selected::at_prior(view, generation, applied, membership, limits);
        return crate::source::apply::stage_import::read(&mut selected, request);
    }
    if let FileRegistryQuery::ExternalRegistration(request) = query {
        let mut selected = super::Selected::at_prior(view, generation, applied, membership, limits);
        return crate::source::external::read(&mut selected, request);
    }
    if let FileRegistryQuery::ExternalSnapshots {
        tenant, principal, ..
    } = query
    {
        let mut selected = super::Selected::at_prior(view, generation, applied, membership, limits);
        if !super::producer(&mut selected, tenant, principal)? {
            return Ok(None);
        }
    }
    read_file_registry(view, generation, applied, query).map(Some)
}

fn read_file_registry(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &FileRegistryQuery,
) -> io::Result<FileRegistryObservation> {
    let get = |key: Vec<u8>| {
        view.read(Family::State, &key)
            .map_err(error)?
            .map(|raw| decode(generation, applied.index, &key, &raw))
            .transpose()
    };
    use FileRegistryQuery as Query;
    Ok(match query {
        Query::FileSpaceById { file_space_id } => {
            FileRegistryObservation::FileSpace(by_id(generation, file_space_id, get)?)
        }
        Query::FileSpaceByName {
            space_type,
            catalog,
            schema,
            name,
        } => FileRegistryObservation::FileSpace(by_name(
            generation,
            *space_type,
            catalog,
            schema,
            name,
            get,
        )?),
        Query::ListFileSpaces {
            space_type,
            catalog,
            schema,
        } => FileRegistryObservation::FileSpaces(list_spaces(
            view,
            generation,
            applied.index,
            *space_type,
            catalog.as_deref(),
            schema.as_deref(),
        )?),
        Query::StorageProfileCurrent { name } => {
            FileRegistryObservation::StorageProfile(current_profile(generation, name, get)?)
        }
        Query::StorageProfileRevision {
            name,
            incarnation_id,
            revision,
        } => FileRegistryObservation::StorageProfile(profile_revision(
            generation,
            name,
            incarnation_id,
            *revision,
            get,
        )?),
        Query::StageImport(_) | Query::StageWork(_) => {
            return Err(error("missing Stage import authority"))
        }
        Query::ExternalRegistration(_) => {
            return Err(error("missing external registration authority"))
        }
        Query::ExternalSnapshots {
            tenant,
            dataset,
            version,
            ..
        } => {
            use meta_protocol::source::file::declaration::{declaration_key, declaration_prefix};
            let mut result = Vec::new();
            let mut bytes = 0usize;
            let mut collect = |cell| {
                let SourceCell::SnapshotRegistration(saved) = cell else {
                    return Err(corrupt("snapshot key has wrong cell kind"));
                };
                if saved.snapshot.tenant != *tenant || saved.snapshot.dataset_uri != *dataset {
                    return Err(corrupt("snapshot URI differs from exact dataset"));
                }
                bytes = bytes.saturating_add(
                    tenant.len() + dataset.len() + saved.snapshot.manifest_path.len() + 128,
                );
                if bytes > MAX_FILE_REGISTRY_READ_BYTES
                    || result.len() >= MAX_FILE_REGISTRY_READ_RECORDS
                {
                    return Err(error("snapshot list exceeds bounded read capacity"));
                }
                result.push(*saved);
                Ok(())
            };
            if let Some(v) = version {
                if let Some(cell) =
                    get(declaration_key(generation, tenant, dataset, *v).map_err(error)?)?
                {
                    collect(cell)?;
                }
            } else {
                let prefix = declaration_prefix(generation, tenant, dataset).map_err(error)?;
                scan_prefix(view, generation, applied.index, prefix, collect)?
                    .map_err(|_| error("snapshot list exceeds bounded read capacity"))?;
            }
            FileRegistryObservation::ExternalSnapshots(result)
        }
        Query::ListStorageProfiles => FileRegistryObservation::StorageProfiles(list_profiles(
            view,
            generation,
            applied.index,
        )?),
    })
}

#[cfg(test)]
mod tests;

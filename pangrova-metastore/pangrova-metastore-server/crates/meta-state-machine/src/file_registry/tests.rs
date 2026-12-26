use super::*;
use meta_protocol::{
    command_model::InstantValue,
    source_file_model::{
        file_space_id, managed_root, storage_profile_incarnation, FileStorageType,
        StorageProfileDefinition,
    },
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity,
};
use std::{ffi::OsStr, fs};

const GENERATION: u64 = 7;
const APPLIED: PersistedLogId = PersistedLogId {
    term: 3,
    node_id: 1,
    index: 9,
};

fn with_registry(case: &str, test: impl FnOnce(&GroupDb, BatchLimits)) {
    let path =
        std::env::temp_dir().join(format!("meta-file-registry-{case}-{}", std::process::id()));
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&path).unwrap();
    let path = fs::canonicalize(path).unwrap();
    let directory = GroupDirectory::new(&path, OsStr::new("registry")).unwrap();
    let identity = StorageIdentity::new(b"file-registry", b"file-format", 128).unwrap();
    // Physical pages can be smaller than the logical FILE read budget.
    let limits = BatchLimits::new(128, 16 * 1024, 2 * 1024 * 1024, 2 * 1024 * 1024).unwrap();
    let db = GroupDb::create_new(&directory, &identity, limits).unwrap();
    test(&db, limits);
    drop(db);
    fs::remove_dir_all(path).unwrap();
}

fn put(db: &GroupDb, limits: BatchLimits, cells: &[SourceCell]) {
    let mut batch = AtomicBatch::new(limits);
    for cell in cells {
        batch
            .put(
                Family::State,
                &cell.key(GENERATION).unwrap(),
                &cell.encode(APPLIED.index).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
}

#[test]
fn list_excludes_oversized_values_at_the_next_prefix() {
    with_registry("boundary", |db, limits| {
        let prefix = file_registry_prefix(GENERATION).unwrap();
        let next = meta_protocol::state_model::prefix_upper_bound(&prefix).unwrap();
        let mut batch = AtomicBatch::new(limits);
        batch
            .put(Family::State, &next, &vec![1; SOURCE_PAGE_BYTES + 1])
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let view = db.read_view().unwrap();
        assert_eq!(
            read_file_registry(
                &view,
                GENERATION,
                APPLIED,
                &FileRegistryQuery::ListStorageProfiles
            )
            .unwrap(),
            FileRegistryObservation::StorageProfiles(Vec::new())
        );
    });
}

#[test]
fn duplicate_name_for_one_space_is_rejected_before_filtering() {
    with_registry("spaces", |db, limits| {
        let id = file_space_id(b"registry-space");
        let space_type = FileSpaceType::Stage;
        let at = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let state = FileSpaceState {
            id,
            space_type,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "stage".into(),
            external: false,
            storage_profile: String::new(),
            location: String::new(),
            managed_root: managed_root(space_type, &id),
            directory_enabled: true,
            comment: String::new(),
            owner: "writer".into(),
            created_at: at,
            updated_at: at,
        };
        let name = |label: &str| {
            SourceCell::FileSpaceName(Box::new(FileSpaceNameIndex {
                file_space_id: id,
                space_type,
                catalog: state.catalog.clone(),
                schema: state.schema.clone(),
                name: label.into(),
            }))
        };
        let canonical = name(&state.name);
        let alias = name("alias");
        // The duplicate sorts first. A map that silently replaces entries
        // would retain the matching name and lose evidence of corruption.
        assert!(alias.key(GENERATION).unwrap() < canonical.key(GENERATION).unwrap());
        put(
            db,
            limits,
            &[SourceCell::FileSpace(Box::new(state.clone())), canonical],
        );
        let view = db.read_view().unwrap();
        let list = FileRegistryQuery::ListFileSpaces {
            space_type,
            catalog: None,
            schema: None,
        };
        for point in [
            FileRegistryQuery::FileSpaceById { file_space_id: id },
            FileRegistryQuery::FileSpaceByName {
                space_type,
                catalog: state.catalog.clone(),
                schema: state.schema.clone(),
                name: state.name.clone(),
            },
        ] {
            assert_eq!(
                read_file_registry(&view, GENERATION, APPLIED, &point).unwrap(),
                FileRegistryObservation::FileSpace(Some(state.clone()))
            );
        }
        let earlier = PersistedLogId {
            index: APPLIED.index - 1,
            ..APPLIED
        };
        assert_eq!(
            read_file_registry(&view, GENERATION, earlier, &list)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        put(db, limits, &[alias]);
        assert_eq!(
            read_file_registry(&view, GENERATION, APPLIED, &list).unwrap(),
            FileRegistryObservation::FileSpaces(vec![state])
        );
        let latest = db.read_view().unwrap();
        let unrelated = FileRegistryQuery::ListFileSpaces {
            space_type: FileSpaceType::Volume,
            catalog: Some("other".into()),
            schema: None,
        };
        for query in [list, unrelated] {
            assert_eq!(
                read_file_registry(&latest, GENERATION, APPLIED, &query)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
    });
}

#[test]
fn profile_current_requires_the_exact_selected_revision() {
    with_registry("profiles", |db, limits| {
        let name = "media".to_owned();
        let incarnation_id = storage_profile_incarnation(b"profile");
        let original = StorageProfileState {
            definition: StorageProfileDefinition {
                name: name.clone(),
                storage_type: FileStorageType::S3,
                bucket: "bucket".into(),
                prefix: "prefix".into(),
                endpoint: "https://s3.example".into(),
                region: "us".into(),
                options: Vec::new(),
            },
            incarnation_id,
            revision: 1,
        };
        let current = FileRegistryQuery::StorageProfileCurrent { name: name.clone() };
        let list = FileRegistryQuery::ListStorageProfiles;
        let historical = FileRegistryQuery::StorageProfileRevision {
            name: name.clone(),
            incarnation_id,
            revision: 1,
        };
        put(
            db,
            limits,
            &[SourceCell::StorageProfile(Box::new(original.clone()))],
        );
        {
            let view = db.read_view().unwrap();
            assert_eq!(
                read_file_registry(&view, GENERATION, APPLIED, &historical).unwrap(),
                FileRegistryObservation::StorageProfile(Some(original.clone()))
            );
            assert_eq!(
                read_file_registry(&view, GENERATION, APPLIED, &current).unwrap(),
                FileRegistryObservation::StorageProfile(None)
            );
        }
        // Place historical revisions and the exact selected row on separate pages.
        let revision = SOURCE_PAGE_RECORDS as u64 + 2;
        let history: Vec<_> = (2..revision)
            .map(|revision| {
                SourceCell::StorageProfile(Box::new(StorageProfileState {
                    revision,
                    ..original.clone()
                }))
            })
            .collect();
        put(db, limits, &history);
        let index = StorageProfileCurrentIndex {
            name,
            incarnation_id,
            revision,
        };
        put(
            db,
            limits,
            &[SourceCell::StorageProfileCurrent(Box::new(index))],
        );
        {
            let view = db.read_view().unwrap();
            for query in [&current, &list] {
                assert_eq!(
                    read_file_registry(&view, GENERATION, APPLIED, query)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidData
                );
            }
        }
        let selected = StorageProfileState {
            revision,
            ..original
        };
        put(
            db,
            limits,
            &[SourceCell::StorageProfile(Box::new(selected.clone()))],
        );
        let view = db.read_view().unwrap();
        assert_eq!(
            read_file_registry(&view, GENERATION, APPLIED, &current).unwrap(),
            FileRegistryObservation::StorageProfile(Some(selected.clone()))
        );
        assert_eq!(
            read_file_registry(&view, GENERATION, APPLIED, &list).unwrap(),
            FileRegistryObservation::StorageProfiles(vec![selected])
        );
    });
}

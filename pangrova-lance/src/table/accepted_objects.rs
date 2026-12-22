//! Positive object receipt inventory for an already accepted snapshot. Both
//! user data/Blob files and hidden row-lineage carriers use the same exact
//! path, base-id and version receipt resolution; nothing is discovered here.
use std::collections::{BTreeMap, HashMap, HashSet};

use lance_core::{Error, Result};
use lance_table::format::overlay::TOMBSTONE_FIELD_ID;
use lance_table::format::{
    DataFile, DeletionFile, IndexFile, IndexMetadata, Manifest, ROW_CREATED_AT_VERSION_FIELD_ID, ROW_ID_FIELD_ID,
    ROW_LAST_UPDATED_AT_VERSION_FIELD_ID,
};
use lance_table::io::deletion::deletion_file_path;
use object_store::path::Path;

use crate::storage::exact_object::ExactObject;

/// Identity of the exact accepted manifest bytes in this independent scope.
/// The verified receipt and digest, not a human label or version number alone,
/// fence logical row capabilities across historical snapshots and clones.
/// The admission also owns one immutable receipt inventory. Equal manifest
/// bytes alone do not permit transferring a previously decoded visibility
/// capability into a second independent provider/receipt admission.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct SnapshotAuthority {
    admission_id: uuid::Uuid,
    path: Path,
    version: u64,
    sha256: String,
}

impl SnapshotAuthority {
    pub(crate) fn verified(path: Path, version: u64, sha256: String) -> Self {
        Self {
            admission_id: uuid::Uuid::new_v4(),
            path,
            version,
            sha256,
        }
    }
}

/// The exact file carrier selected by the admitted manifest, together with
/// its original provider base and physical row bound.
#[derive(Debug, Clone)]
pub(crate) struct DataFileLocation {
    pub(crate) base: Option<u32>,
    pub(crate) path: Path,
    pub(crate) physical_rows: u64,
}

#[derive(Clone)]
pub(crate) struct AcceptedObjects {
    pub(crate) authority: SnapshotAuthority,
    pub(crate) base_roots: HashMap<Option<u32>, Path>,
    pub(crate) receipts: HashMap<(Option<u32>, Path), ExactObject>,
}

impl AcceptedObjects {
    pub(crate) fn require_manifest(&self, manifest: &Manifest) -> Result<()> {
        if manifest.version != self.authority.version {
            return Err(Error::invalid_input(
                "Manifest version differs from accepted exact authority",
            ));
        }
        Ok(())
    }

    pub(crate) fn root(&self, base: Option<u32>) -> Result<&Path> {
        self.base_roots
            .get(&base)
            .ok_or_else(|| Error::invalid_input("Missing authorized object base"))
    }

    pub(crate) fn require(&self, base: Option<u32>, path: &Path) -> Result<&ExactObject> {
        if !path.prefix_matches(self.root(base)?) {
            return Err(Error::invalid_input(
                "Accepted object lies outside its authorized base",
            ));
        }
        self.receipts
            .get(&(base, path.clone()))
            .filter(|object| object.location() == path)
            .ok_or_else(|| {
                Error::invalid_input(
                    "Physical object is absent from the accepted exact receipt inventory",
                )
            })
    }

    pub(crate) fn file_path(&self, manifest: &Manifest, file: &DataFile) -> Result<Path> {
        self.require_manifest(manifest)?;
        let root = self.root(file.base_id)?;
        let is_dataset_root = match file.base_id {
            None => true,
            Some(id) => {
                manifest
                    .base_paths
                    .get(&id)
                    .ok_or_else(|| Error::invalid_input("Missing accepted base definition"))?
                    .is_dataset_root
            }
        };
        let relative = Path::parse(&file.path)?;
        if relative.as_ref().is_empty() || relative.as_ref() != file.path {
            return Err(Error::invalid_input(
                "Missing canonical accepted relative file location",
            ));
        }
        let directory = if is_dataset_root {
            root.clone().join("data")
        } else {
            root.clone()
        };
        Ok(Path::from_iter(directory.parts().chain(relative.parts())))
    }

    /// Resolve only official declared index file metadata under the accepted
    /// provider base. Lance's index format owns _indices/<segment UUID> and
    /// the relative file path; callers never supply a replacement object key.
    /// This method does not prove that all dependencies of the index are
    /// declared (system/implementation-specific dependencies are separate).
    pub(crate) fn index_file_path(
        &self,
        manifest: &Manifest,
        index: &IndexMetadata,
        file: &IndexFile,
    ) -> Result<Path> {
        self.require_manifest(manifest)?;
        // Positive index paths on the primary or an authorized dataset-root
        // base are qualified here. Do not guess a foreign/non-dataset layout.
        if let Some(id) = index.base_id {
            if !manifest
                .base_paths
                .get(&id)
                .is_some_and(|base| base.is_dataset_root)
            {
                return Err(Error::invalid_input(
                    "Index file requires an accepted dataset-root base",
                ));
            }
        }
        let relative = Path::parse(&file.path)?;
        if relative.as_ref().is_empty() || relative.as_ref() != file.path {
            return Err(Error::invalid_input(
                "Missing canonical declared index file path",
            ));
        }
        let directory = self.root(index.base_id)?.clone()
            .join("_indices").join(index.uuid.to_string());
        Ok(Path::from_iter(directory.parts().chain(relative.parts())))
    }

    pub(crate) fn index_file(
        &self,
        manifest: &Manifest,
        index: &IndexMetadata,
        file: &IndexFile,
    ) -> Result<&ExactObject> {
        let path = self.index_file_path(manifest, index, file)?;
        let receipt = self.require(index.base_id, &path)?;
        if file.size_bytes != receipt.size() {
            return Err(Error::invalid_input(
                "Declared index file size differs from accepted exact receipt",
            ));
        }
        Ok(receipt)
    }

    pub(crate) fn deletion_path(
        &self,
        manifest: &Manifest,
        fragment: u64,
        deletion: &DeletionFile,
    ) -> Result<Path> {
        self.require_manifest(manifest)?;
        deletion.validate_location()?;
        if deletion.is_inline() {
            return Err(Error::invalid_input("Inline deletion is owned by its manifest, not a separate object"));
        }
        // Deletion locations are relative to a dataset root even when a data
        // file uses a non-dataset base. Follow the official format helper.
        if let Some(id) = deletion.base_id {
            if !manifest
                .base_paths
                .get(&id)
                .is_some_and(|base| base.is_dataset_root)
            {
                return Err(Error::invalid_input(
                    "Deletion file requires an accepted dataset-root base",
                ));
            }
        }
        Ok(deletion_file_path(
            self.root(deletion.base_id)?,
            fragment,
            deletion,
        ))
    }

    pub(crate) fn file(&self, manifest: &Manifest, file: &DataFile) -> Result<ExactObject> {
        let expected = self.file_path(manifest, file)?;
        let receipt = self.require(file.base_id, &expected)?;
        if file
            .file_size_bytes
            .get()
            .is_some_and(|size| size.get() != receipt.size())
        {
            return Err(Error::invalid_input(
                "Accepted physical file size differs from exact receipt",
            ));
        }
        Ok(receipt.clone())
    }
}

/// One accepted physical field map. Hidden lineage fields are recognized by
/// reserved signed IDs; they are never interpreted as user schema IDs. The
/// format permits an unmapped field (-1 column), a superseded physical field
/// tombstone (-2 ID), and extra physical columns
/// without a corresponding recorded field ID.
pub(crate) fn physical_field_map(file: &DataFile) -> Result<BTreeMap<i32, u32>> {
    if file.column_indices.len() < file.fields.len() {
        return Err(Error::invalid_input(
            "Incomplete accepted field-to-column mapping",
        ));
    }
    let mut mapping = BTreeMap::new();
    let mut fields = HashSet::new();
    let mut columns = HashSet::new();
    for (&field, &column) in file.fields.iter().zip(file.column_indices.iter()) {
        let lineage = matches!(
            field,
            ROW_ID_FIELD_ID
                | ROW_CREATED_AT_VERSION_FIELD_ID
                | ROW_LAST_UPDATED_AT_VERSION_FIELD_ID
        );
        let tombstone = field == TOMBSTONE_FIELD_ID;
        if (field < 0 && !lineage && !tombstone)
            || column < -1
            || (!tombstone && !fields.insert(field))
        {
            return Err(Error::invalid_input(
                "Invalid or duplicate accepted physical field",
            ));
        }
        if column >= 0 {
            let column = column as u32;
            if !columns.insert(column) {
                return Err(Error::invalid_input(
                    "Ambiguous accepted field-to-column mapping",
                ));
            }
            if !tombstone {
                mapping.insert(field, column);
            }
        }
    }
    Ok(mapping)
}

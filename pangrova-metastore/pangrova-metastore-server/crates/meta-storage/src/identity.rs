use std::ffi::OsStr;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

// Local hard-state metadata keys. This is a candidate physical format;
// future S05/S08 final storage format must explicitly agree these reserved
// keys. No external GroupId or epoch encoding is defined here.
pub(crate) const IDENTITY_KEY: &[u8] = b"\x00meta-storage-identity";
pub(crate) const FORMAT_KEY: &[u8] = b"\x00meta-storage-format";

#[derive(Debug)]
pub enum IdentityError {
    Invalid(&'static str),
    Io(io::Error),
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => f.write_str(reason),
            Self::Io(err) => write!(f, "group storage directory I/O: {err}"),
        }
    }
}

impl std::error::Error for IdentityError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Invalid(_) => None,
        }
    }
}

impl From<io::Error> for IdentityError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

/// Canonical bytes from the single typed model and its explicit storage
/// format marker. This layer validates bounds and equality, not semantics.
#[derive(Clone, Eq, PartialEq)]
pub struct StorageIdentity {
    canonical: Vec<u8>,
    format: Vec<u8>,
}

impl fmt::Debug for StorageIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageIdentity")
            .field("canonical_length", &self.canonical.len())
            .field("format_length", &self.format.len())
            .finish()
    }
}

impl StorageIdentity {
    pub fn new(
        canonical_identity: &[u8],
        storage_format: &[u8],
        max_identity_bytes: usize,
    ) -> Result<Self, IdentityError> {
        let total = canonical_identity.len().checked_add(storage_format.len());
        if canonical_identity.is_empty()
            || storage_format.is_empty()
            || total.is_none_or(|size| size > max_identity_bytes)
        {
            return Err(IdentityError::Invalid(
                "missing or oversized storage identity",
            ));
        }
        Ok(Self {
            canonical: canonical_identity.to_vec(),
            format: storage_format.to_vec(),
        })
    }

    pub(crate) fn canonical(&self) -> &[u8] {
        &self.canonical
    }

    pub(crate) fn format(&self) -> &[u8] {
        &self.format
    }
}

/// Operator-owned, canonical local root plus a single directory component.
/// Never construct this from an RPC-supplied path; the typed placement
/// supervisor chooses the component. The operator root must not be
/// writable by other principals or concurrently renamed by an outsider.
#[derive(Clone, Debug)]
pub struct GroupDirectory {
    root: PathBuf,
    path: PathBuf,
}

impl GroupDirectory {
    pub fn new(root: &Path, component: &OsStr) -> Result<Self, IdentityError> {
        let mut components = Path::new(component).components();
        match (components.next(), components.next()) {
            (Some(Component::Normal(name)), None) if name == component => {}
            _ => {
                return Err(IdentityError::Invalid(
                    "group directory must be a single component",
                ))
            }
        }
        if !root.is_absolute() {
            return Err(IdentityError::Invalid(
                "operator storage root must be absolute",
            ));
        }
        let value = Self {
            root: root.to_owned(),
            path: root.join(component),
        };
        value.validate_root()?;
        Ok(value)
    }

    fn validate_root(&self) -> Result<(), IdentityError> {
        for ancestor in self.root.ancestors() {
            let meta = fs::symlink_metadata(ancestor)?;
            if !meta.is_dir() || meta.file_type().is_symlink() {
                return Err(IdentityError::Invalid(
                    "storage root has non-directory or symlink component",
                ));
            }
        }
        if fs::canonicalize(&self.root)? != self.root {
            return Err(IdentityError::Invalid("storage root is not canonical"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&self.root)?.permissions().mode();
            if mode & 0o022 != 0 {
                return Err(IdentityError::Invalid(
                    "operator storage root is writable by another principal",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn create_new_directory(&self) -> Result<(), IdentityError> {
        self.validate_root()?;
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        // Exclusive create; never delete/reuse a partially initialized path.
        builder.create(&self.path)?;
        self.validate_existing_directory()
    }

    pub(crate) fn validate_existing_directory(&self) -> Result<(), IdentityError> {
        self.validate_root()?;
        let meta = fs::symlink_metadata(&self.path)?;
        if !meta.is_dir()
            || meta.file_type().is_symlink()
            || fs::canonicalize(&self.path)? != self.path
        {
            return Err(IdentityError::Invalid(
                "group directory is not an exact local directory",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o022 != 0 {
                return Err(IdentityError::Invalid(
                    "group directory is writable by another principal",
                ));
            }
        }
        Ok(())
    }

    /// Fixed private artifact child of the same trusted physical group.
    /// Only fresh group provisioning calls this; never repair on reopen.
    pub(crate) fn create_snapshot_directory(&self) -> Result<(), IdentityError> {
        self.validate_existing_directory()?;
        let path = self.path.join("meta-snapshots");
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        self.validate_snapshot_directory()?;
        fs::File::open(&self.path)?.sync_all()?;
        Ok(())
    }

    pub(crate) fn validate_snapshot_directory(&self) -> Result<PathBuf, IdentityError> {
        self.validate_existing_directory()?;
        let path = self.path.join("meta-snapshots");
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_dir() || meta.file_type().is_symlink() || fs::canonicalize(&path)? != path {
            return Err(IdentityError::Invalid(
                "snapshot directory is not an exact local group child",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(IdentityError::Invalid("snapshot directory is not private"));
            }
        }
        Ok(path)
    }

    pub(crate) fn sync_parent(&self) -> Result<(), IdentityError> {
        fs::File::open(&self.root)?.sync_all()?;
        Ok(())
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_is_opaque_exact_and_bounded() {
        let a = StorageIdentity::new(&[0, 255, 1], b"format", 9).unwrap();
        let b = StorageIdentity::new(&[0, 255, 1], b"format", 9).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.canonical(), &[0, 255, 1]);
        assert_eq!(a.format(), b"format");
        assert_ne!(a, StorageIdentity::new(&[0, 255, 2], b"format", 9).unwrap());
        assert!(StorageIdentity::new(b"", b"format", 9).is_err());
        assert!(StorageIdentity::new(b"identity", b"", 9).is_err());
        assert!(StorageIdentity::new(&[0, 255, 1], b"format", 8).is_err());
    }

    #[test]
    fn snapshot_child_is_private_exclusive_and_never_repaired_on_open() {
        let root =
            std::env::temp_dir().join(format!("v17-snapshot-path-test-{}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let d = GroupDirectory::new(&root, OsStr::new("a")).unwrap();
        d.create_new_directory().unwrap();
        assert!(d.validate_snapshot_directory().is_err());
        d.create_snapshot_directory().unwrap();
        let snapshots = d.validate_snapshot_directory().unwrap();
        assert_eq!(snapshots, d.path().join("meta-snapshots"));
        assert!(d.create_snapshot_directory().is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::{symlink, PermissionsExt};
            fs::set_permissions(&snapshots, fs::Permissions::from_mode(0o755)).unwrap();
            assert!(d.validate_snapshot_directory().is_err());
            fs::set_permissions(&snapshots, fs::Permissions::from_mode(0o700)).unwrap();
            fs::remove_dir(&snapshots).unwrap();
            symlink(&root, &snapshots).unwrap();
            assert!(d.validate_snapshot_directory().is_err());
            assert!(d.create_snapshot_directory().is_err());
            fs::remove_file(&snapshots).unwrap();
        }
        #[cfg(not(unix))]
        fs::remove_dir(&snapshots).unwrap();
        assert!(d.validate_snapshot_directory().is_err());
        assert!(!snapshots.exists());
        fs::remove_dir(d.path()).unwrap();
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn only_exact_operator_child_and_exclusive_creation() {
        let root = std::env::temp_dir().join(format!("v17-group-path-test-{}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let good = GroupDirectory::new(&root, OsStr::new("group-one")).unwrap();
        assert!(good.validate_existing_directory().is_err());
        assert!(!good.path().exists());
        for bad in ["", ".", "..", "a/b", "/absolute"] {
            assert!(GroupDirectory::new(&root, OsStr::new(bad)).is_err());
        }
        good.create_new_directory().unwrap();
        good.validate_existing_directory().unwrap();
        good.sync_parent().unwrap();
        assert!(good.create_new_directory().is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let bad = GroupDirectory::new(&root, OsStr::new("link")).unwrap();
            symlink(good.path(), bad.path()).unwrap();
            assert!(bad.validate_existing_directory().is_err());
            assert!(bad.create_new_directory().is_err());
            assert!(GroupDirectory::new(bad.path(), OsStr::new("child")).is_err());
            fs::remove_file(bad.path()).unwrap();
        }
        fs::remove_dir(good.path()).unwrap();
        fs::remove_dir(root).unwrap();
    }
}

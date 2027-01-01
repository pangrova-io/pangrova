//! Live WAL custody for the single serialized writer. The restart check uses
//! persisted MANIFEST evidence separately. No write outcome is inferred here.
pub(super) mod manifest;

use super::GroupError;
use std::{fs, io, path::Path};

/// RocksDB LogFileName uses a nonzero u64 and at least six decimal digits.
/// Recovery, pre-write inspection and rollback must select the same files.
fn number(name: &std::ffi::OsStr) -> Option<u64> {
    let stem = name.to_str()?.strip_suffix(".log")?;
    if !(6..=20).contains(&stem.len())
        || (stem.len() > 6 && stem.starts_with('0'))
        || !stem.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    stem.parse().ok().filter(|n| *n != 0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Wal {
    pub(super) number: u64,
    pub(super) len: u64,
    #[cfg(unix)]
    file_id: (u64, u64),
}

impl Wal {
    fn from_metadata(number: u64, metadata: &fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            number,
            len: metadata.len(),
            #[cfg(unix)]
            file_id: (metadata.dev(), metadata.ino()),
        }
    }

    fn same_file(&self, other: &Self) -> bool {
        #[cfg(unix)]
        if self.file_id != other.file_id {
            return false;
        }
        self.number == other.number
    }

    /// Every ordinary writable open creates a WAL even before the first
    /// write. An empty regular WAL is valid, a missing one is not.
    pub(super) fn newest(directory: &Path) -> Result<Self, GroupError> {
        inventory(directory)
            .map_err(GroupError::DirectoryIo)?
            .pop()
            .ok_or(GroupError::MissingWal)
    }

    /// SwitchMemtable creates its successor before retiring the old log.
    /// This store uses neither WAL recycling nor async precreation. Under
    /// the writer lock a higher number can start empty. The same live log
    /// must retain the prefix observed before the preceding operation.
    /// The observation is local to this live handle. It cannot establish
    /// the presence of an unseen rotation or prove record completeness.
    pub(super) fn prepare(&mut self, directory: &Path) -> Result<Vec<Self>, GroupError> {
        let files = inventory(directory).map_err(GroupError::DirectoryIo)?;
        let newest = files.last().ok_or(GroupError::MissingWal)?;
        if newest.number < self.number
            || (newest.number == self.number && (!self.same_file(newest) || newest.len < self.len))
        {
            return Err(GroupError::MissingWal);
        }
        *self = *newest;
        Ok(files)
    }
}

pub(super) fn inventory(directory: &Path) -> io::Result<Vec<Wal>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let Some(number) = number(&entry.file_name()) else {
            continue;
        };
        // DirEntry::metadata does not follow symlinks. Older, already
        // flushed WALs may disappear during enumeration.
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if metadata.is_file() {
            files.push(Wal::from_metadata(number, &metadata));
        }
    }
    files.sort_unstable_by_key(|file| file.number);
    Ok(files)
}

/// A synchronous WriteBatch may fail after the OS accepted only a prefix
/// (ENOSPC or RLIMIT_FSIZE). Restore only growth during this serialized call.
/// Never truncate a replacement for a previously observed file.
pub(super) fn rollback(directory: &Path, before: &[Wal]) -> io::Result<()> {
    for current in inventory(directory)? {
        let old = match before.binary_search_by_key(&current.number, |file| file.number) {
            Ok(index) if current.same_file(&before[index]) => before[index].len,
            Ok(_) => return Err(io::Error::other("RocksDB WAL changed before rollback")),
            Err(_) => 0,
        };
        if current.len <= old {
            continue;
        }
        let path = directory.join(format!("{:06}.log", current.number));
        let file = match fs::OpenOptions::new().write(true).open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if Wal::from_metadata(current.number, &file.metadata()?) != current {
            return Err(io::Error::other("RocksDB WAL changed during rollback"));
        }
        file.set_len(old)?;
        file.sync_all()?;
    }
    Ok(())
}

//! Additional, read-only check for the pinned RocksDB 11.8.1 format.
//!
//! DBImpl::MarkLogsSynced adds only strictly inactive WALs to the MANIFEST.
//! A WAL with a larger file number must therefore exist. RocksDB checks the
//! recorded files themselves but does not require that successor. The only
//! two emitters are ApplyWALToManifest and WriteCurrentStateToManifest. Both
//! write dedicated WAL additions, separate from CF edits and atomic groups.
//!
//! Run only after native read-only recovery has validated record checksums
//! and decoded the VersionEdits. Never replay data, infer a commit or modify
//! the directory here. A truncated live WAL at a record boundary cannot be
//! detected by this rule.
use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "inconsistent or unsupported RocksDB WAL manifest",
    )
}

fn selected(directory: &Path) -> io::Result<PathBuf> {
    let mut name = String::new();
    // MANIFEST-, up to 20 decimal digits, LF and one extra byte for overflow.
    fs::File::open(directory.join("CURRENT"))?
        .take(31)
        .read_to_string(&mut name)?;
    let name = name.strip_suffix('\n').ok_or_else(invalid)?;
    let number = name
        .strip_prefix("MANIFEST-")
        .ok_or_else(invalid)?
        .parse::<u64>()
        .map_err(|_| invalid())?;
    if number == 0 || name != format!("MANIFEST-{number:06}") {
        return Err(invalid());
    }
    Ok(directory.join(name))
}

pub(in crate::group) struct Manifest {
    path: PathBuf,
    file: fs::File,
    metadata: fs::Metadata,
}

impl Manifest {
    pub(in crate::group) fn open(directory: &Path) -> io::Result<Self> {
        let path = selected(directory)?;
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.is_file() || metadata.len() == 0 {
            return Err(invalid());
        }
        let file = fs::File::open(&path)?;
        Ok(Self {
            path,
            file,
            metadata,
        })
    }

    pub(in crate::group) fn max_closed_wal(self, directory: &Path) -> io::Result<u64> {
        let max = scan(&self.file, self.metadata.len())?;
        let after = fs::symlink_metadata(&self.path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let opened = self.file.metadata()?;
            if opened.ino() != after.ino() || opened.dev() != after.dev() {
                return Err(invalid());
            }
        }
        if !after.is_file()
            || after.len() != self.metadata.len()
            || after.modified()? != self.metadata.modified()?
            || selected(directory)? != self.path
        {
            return Err(invalid());
        }
        Ok(max)
    }
}

// db/log_format.h. MANIFEST uses ordinary, uncompressed, nonrecycled frames.
const BLOCK: usize = 32 * 1024;
const HEADER: usize = 7;

struct Records<R> {
    input: R,
    unread: u64,
    block: Vec<u8>,
    pos: usize,
    end: usize,
    more: bool,
}

impl<R: Read> Records<R> {
    fn frame(&mut self) -> io::Result<bool> {
        let left = &self.block[self.end..];
        if left.len() < HEADER {
            // Only the final 1..6 bytes of a complete block can be padding.
            if !left.is_empty() && (self.block.len() != BLOCK || left.iter().any(|b| *b != 0)) {
                return Err(invalid());
            }
            if self.unread == 0 {
                return if self.more { Err(invalid()) } else { Ok(false) };
            }
            self.block.resize(self.unread.min(BLOCK as u64) as usize, 0);
            self.input.read_exact(&mut self.block)?;
            self.unread -= self.block.len() as u64;
            self.end = 0;
        }
        let header = self
            .block
            .get(self.end..self.end + HEADER)
            .ok_or_else(invalid)?;
        self.pos = self.end + HEADER;
        self.end = self.pos + usize::from(u16::from_le_bytes([header[4], header[5]]));
        self.more = match (self.more, header[6]) {
            (false, 1) | (true, 4) => false, // FULL or LAST
            (false, 2) | (true, 3) => true,  // FIRST or MIDDLE
            _ => return Err(invalid()),
        };
        if self.end > self.block.len() || (self.more && self.end != BLOCK) {
            return Err(invalid());
        }
        Ok(true)
    }

    // Read a varint across physical block boundaries, never across edits.
    fn field(&mut self) -> io::Result<Option<u64>> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            if self.pos == self.end {
                if !self.more {
                    return if shift == 0 { Ok(None) } else { Err(invalid()) };
                }
                self.frame()?;
            }
            if self.pos == self.end {
                return Err(invalid());
            }
            let byte = self.block[self.pos];
            self.pos += 1;
            if shift == 63 && byte > 1 {
                return Err(invalid());
            }
            value |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(Some(value));
            }
        }
        Err(invalid())
    }

    fn number(&mut self) -> io::Result<u64> {
        self.field()?.ok_or_else(invalid)
    }
}

fn scan(reader: impl Read, size: u64) -> io::Result<u64> {
    // In db/version_edit.h and db/wal_edit.h, synced WAL additions have
    // dedicated records. Skip unrelated records without inspecting file
    // metadata or arbitrary keys for a matching byte sequence.
    const LEGACY_WAL_ADDITION: u64 = (1 << 13) + 4;
    const WAL_ADDITION_2: u64 = (1 << 13) + 7;
    let mut edits = Records {
        input: reader,
        unread: size,
        block: Vec::new(),
        pos: 0,
        end: 0,
        more: false,
    };
    let mut max = 0;
    while edits.frame()? {
        let mut added = 0;
        while let Some(tag) = edits.field()? {
            match tag {
                // PrevLogNumber, NextFileNumber, MaxColumnFamily, LastSequence.
                9 | 3 | 203 | 4 if added == 0 => {
                    edits.number()?;
                }
                WAL_ADDITION_2 => {
                    let len = edits.number()?;
                    let wal = edits.number()?;
                    if wal == 0 || edits.number()? != 2 {
                        return Err(invalid());
                    }
                    let size = edits.number()?;
                    if size == 0 || edits.number()? != 1 {
                        return Err(invalid());
                    }
                    let bytes = |v: u64| u64::from(v.ilog2() / 7 + 1);
                    if len != bytes(wal) + 1 + bytes(size) + 1 {
                        return Err(invalid());
                    }
                    added = added.max(wal);
                }
                LEGACY_WAL_ADDITION => return Err(invalid()),
                _ if added != 0 => return Err(invalid()),
                _ => {
                    while edits.more {
                        edits.frame()?;
                    }
                    break;
                }
            }
        }
        max = max.max(added);
    }
    Ok(max)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Framing tests start after native checksum validation. The integration
    // test exercises a damaged checksum through GroupDb::open_existing.
    fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut result = vec![0; 4];
        result.extend(u16::try_from(payload.len()).unwrap().to_le_bytes());
        result.push(kind);
        result.extend(payload);
        result
    }

    fn read(input: &[u8]) -> io::Result<u64> {
        scan(input, input.len() as u64)
    }

    const CLOSED: &[u8] = &[0x87, 0x40, 4, 12, 2, 64, 1];

    #[test]
    fn reads_synced_additions_across_all_block_splits_and_skips_other_edits() {
        let mut edit = vec![9, 0, 3, 99, 0xcb, 1, 1, 4, 6];
        edit.extend(CLOSED);
        edit.extend([0x87, 0x40, 5, 0x90, 1, 2, 7, 1]);
        assert_eq!(read(&frame(1, &edit)).unwrap(), 144);
        for split in 0..edit.len() {
            let mut input = frame(1, &vec![1; BLOCK - 2 * HEADER - split]);
            input.extend(frame(2, &edit[..split]));
            input.extend(frame(4, &edit[split..]));
            assert_eq!(read(&input).unwrap(), 144);
        }

        // A large non-WAL record may contain any bytes, even the exact
        // encoding of a closed WAL. Ignore it through LAST.
        let mut other = frame(2, &vec![1; BLOCK - HEADER]);
        other.extend(frame(3, &vec![2; BLOCK - HEADER]));
        other.extend(frame(4, CLOSED));
        assert_eq!(read(&other).unwrap(), 0);
        for padding in 1..HEADER {
            let mut input = frame(1, &vec![1; BLOCK - HEADER - padding]);
            input.resize(BLOCK, 0);
            input.extend(frame(1, CLOSED));
            assert_eq!(read(&input).unwrap(), 12);
        }
    }

    #[test]
    fn rejects_ambiguous_framing_and_unsupported_additions() {
        for input in [
            frame(1, CLOSED)[..8].to_vec(),
            vec![0; HEADER - 1],
            frame(2, &vec![1; BLOCK - HEADER]),
            frame(2, CLOSED),
            frame(3, CLOSED),
            frame(4, CLOSED),
            frame(5, CLOSED),
            frame(9, CLOSED),
            frame(1, &[0x84, 0x40]),
            frame(1, &[0x87, 0x40, 3, 12, 2, 64, 1]),
            frame(1, &[0x87, 0x40, 4, 12, 2, 64]),
            frame(1, &[0xff; 10]),
        ] {
            assert!(read(&input).is_err());
        }
        let input = frame(1, CLOSED);
        assert!(scan(input.as_slice(), input.len() as u64 + 1).is_err());
    }
}

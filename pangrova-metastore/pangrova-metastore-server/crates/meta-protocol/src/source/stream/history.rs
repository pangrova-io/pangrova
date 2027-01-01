// SPDX-License-Identifier: Apache-2.0
//! Monotonic per-checkpoint ordinals order original commits. An execution
//! locator binds a globally unique execution to one checkpoint and ordinal.
use super::*;
use crate::state::execution_owner_scope;

pub const PAGE_ROWS: usize = 6;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub checkpoint: Id,
    pub epoch: u64,
    pub through_query: Option<String>,
    pub before: Option<u64>,
    pub progress_revision: u64,
}
impl Selection {
    pub fn valid(&self) -> bool {
        self.checkpoint != [0; 16]
            && self.epoch <= i64::MAX as u64
            && positive(self.progress_revision).is_ok()
            && (self.before.is_none() || self.through_query.is_none())
            && self.before.is_none_or(|v| v > 1 && positive(v).is_ok())
            && self
                .through_query
                .as_ref()
                .is_none_or(|v| execution_owner_scope(v).is_ok())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Terminal {
    pub template: Hash,
    pub stage: Hash,
    pub request: Hash,
    pub shard: Id,
    pub version: u64,
    pub epoch: u64,
    pub inserted: u64,
    pub rows: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    // Only an exact execution lookup projects its original published slots.
    pub terminals: Vec<Terminal>,
    pub total: u64,
    pub rows: Vec<Receipt>,
    pub base: Option<(u64, u64, Hash)>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Position {
    pub checkpoint: Id,
    pub ordinal: u64,
    pub query_id: String,
}
impl Position {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.checkpoint == [0; 16]
            || execution_owner_scope(&self.query_id)?
                != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        positive(self.ordinal)?;
        p.extend(self.checkpoint);
        p.extend(self.ordinal.to_be_bytes());
        framed(p, self.query_id.as_bytes())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            checkpoint: id(r)?,
            ordinal: r.u64()?,
            query_id: String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::Utf8)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Publication {
    Iceberg,
    Event {
        source_version: u64,
        committed_rows: u64,
        committed_stages: u64,
        committed_bytes: u64,
        source_digest: Hash,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub position: Position,
    pub applied: u64,
    pub table_uuid: Id,
    pub fingerprint: Hash,
    pub commit: commit::Commit,
    pub previous_event: Option<Hash>,
    pub publication: Publication,
}
impl Receipt {
    pub fn latest_event(&self) -> Option<Hash> {
        match self.publication {
            Publication::Event {
                committed_rows: 1..,
                ..
            } => Some(self.fingerprint),
            _ => self.previous_event,
        }
    }
    pub fn belongs(
        &self,
        enrollment: &checkpoint::Enrollment,
        progress: &progress::Progress,
    ) -> bool {
        self.position.checkpoint == enrollment.identity.checkpoint
            && self.table_uuid == progress.table_uuid
            && self.position.ordinal <= progress.ordinal
            && (if self.position.ordinal == progress.ordinal {
                self.applied == progress.applied
                    && self.fingerprint == progress.fingerprint
                    && self.latest_event() == progress.last_event
            } else {
                self.applied < progress.applied
            })
            && self.commit.selection(self.fingerprint).is_ok_and(|proof| {
                proof.stream == enrollment.identity.name
                    && proof.incarnation == enrollment.incarnation
                    && proof.provider == enrollment.provider
            })
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.position.append(p)?;
        positive(self.applied)?;
        let proof = self.commit.selection(self.fingerprint)?;
        if self.table_uuid == [0; 16]
            || self.position.checkpoint != proof.checkpoint
            || self.position.ordinal == 1 && self.previous_event.is_some()
            || self.previous_event == Some(self.fingerprint)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.applied.to_be_bytes());
        p.extend(self.table_uuid);
        p.extend(self.fingerprint);
        self.commit.append(p, self.fingerprint)?;
        if let Some(d) = self.previous_event {
            require_hash(&d)?;
        }
        p.extend(self.previous_event.unwrap_or_default());
        match self.publication {
            Publication::Iceberg => {
                if self.previous_event.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
            }
            Publication::Event {
                source_version,
                committed_rows,
                committed_stages,
                committed_bytes,
                source_digest,
            } => {
                let decoded = proof
                    .ranges
                    .iter()
                    .try_fold(0u64, |n, r| n.checked_add(r.decoded))
                    .ok_or(CodecError::Bounds)?;
                if !matches!(source_version, 2 | 3)
                    || decoded != committed_rows
                    || committed_stages > committed_rows
                    || (committed_rows == 0) != (committed_stages == 0)
                    || (committed_rows == 0) != (committed_bytes == 0)
                {
                    return Err(CodecError::Inconsistent);
                }
                require_hash(&source_digest)?;
                p.push(2);
                for value in [
                    source_version,
                    committed_rows,
                    committed_stages,
                    committed_bytes,
                ] {
                    if value > i64::MAX as u64 {
                        return Err(CodecError::Bounds);
                    }
                    p.extend(value.to_be_bytes());
                }
                p.extend(source_digest);
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let position = Position::read(r)?;
        let applied = r.u64()?;
        let table_uuid = id(r)?;
        let fingerprint = hash(r)?;
        let commit = commit::Commit::read(r)?;
        let previous = hash(r)?;
        let publication = match r.u8()? {
            1 => Publication::Iceberg,
            2 => Publication::Event {
                source_version: r.u64()?,
                committed_rows: r.u64()?,
                committed_stages: r.u64()?,
                committed_bytes: r.u64()?,
                source_digest: hash(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            position,
            applied,
            table_uuid,
            fingerprint,
            commit,
            previous_event: (previous != [0; 32]).then_some(previous),
            publication,
        })
    }
}

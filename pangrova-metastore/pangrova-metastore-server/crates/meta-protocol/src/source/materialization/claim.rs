// SPDX-License-Identifier: Apache-2.0
//! Exclusive claims use the exact same identities as the future managed table.
use super::*;
use crate::managed::iceberg::{table_root_key, table_uuid_key, MAX_LOCATION_BYTES};

fn claim_key(g: u64, kind: u8, physical: Vec<u8>) -> Result<Vec<u8>, CodecError> {
    // Recovery substitutes the outer generation once. Do not retain another
    // generation inside the physical identity used for the reverse lookup.
    let generation = generation_prefix(g)?;
    let mut key = prefix(g, kind)?;
    key.extend(
        physical
            .strip_prefix(generation.as_slice())
            .ok_or(CodecError::Inconsistent)?,
    );
    Ok(key)
}

pub fn seed_root_key(g: u64, location: &str) -> Result<Vec<u8>, CodecError> {
    claim_key(g, SEED_ROOT, table_root_key(g, location)?)
}

pub fn seed_uuid_key(g: u64, table_uuid: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    claim_key(g, SEED_UUID, table_uuid_key(g, *table_uuid)?)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SeedClaim {
    Root {
        location: String,
        execution_id: String,
    },
    Uuid {
        table_uuid: [u8; 16],
        execution_id: String,
    },
}

impl Seed {
    pub fn claims(&self) -> [SeedClaim; 2] {
        let execution = &self.request.owner.execution_id;
        [
            SeedClaim::Root {
                location: self.prepared.location.clone(),
                execution_id: execution.clone(),
            },
            SeedClaim::Uuid {
                table_uuid: self.prepared.table_uuid,
                execution_id: execution.clone(),
            },
        ]
    }
}

impl SeedClaim {
    pub fn execution_id(&self) -> &str {
        match self {
            Self::Root { execution_id, .. } | Self::Uuid { execution_id, .. } => execution_id,
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        seed_key(g, self.execution_id())?;
        match self {
            Self::Root { location, .. } => seed_root_key(g, location),
            Self::Uuid { table_uuid, .. } => seed_uuid_key(g, table_uuid),
        }
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.key(1)?;
        match self {
            Self::Root { location, .. } => {
                p.push(SEED_ROOT);
                framed(p, location.as_bytes())?;
            }
            Self::Uuid { table_uuid, .. } => {
                p.push(SEED_UUID);
                p.extend(table_uuid);
            }
        }
        framed(p, self.execution_id().as_bytes())
    }
    pub(super) fn read(tag: u8, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let execution = |r: &mut Cursor<'_>| {
            String::from_utf8(read_frame(r, crate::command::MAX_TEXT_BYTES)?)
                .map_err(|_| CodecError::Utf8)
        };
        match tag {
            SEED_ROOT => Ok(Self::Root {
                location: String::from_utf8(read_frame(r, MAX_LOCATION_BYTES)?)
                    .map_err(|_| CodecError::Utf8)?,
                execution_id: execution(r)?,
            }),
            SEED_UUID => Ok(Self::Uuid {
                table_uuid: id(r)?,
                execution_id: execution(r)?,
            }),
            _ => Err(CodecError::Kind),
        }
    }
}

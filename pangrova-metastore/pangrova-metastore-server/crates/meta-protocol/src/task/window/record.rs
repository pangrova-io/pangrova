//! Generation keys, bounded slot scans and canonical relative record checks for snapshot
//! restore.
use super::identity::TaskWindowIdentity;
use super::roster::TaskWindowRoot;
use super::slot::TaskWindowSlot;
use super::MAX_TASK_WINDOW_SLOTS;
use crate::codec::{CodecError, Cursor};
use crate::command::{framed, read_frame};
use crate::root::directory::EXECUTION_OWNER_SCOPE;
use crate::state;

const ROOT_TAG: u8 = 61;
const SLOT_TAG: u8 = 62;

fn key(identity: &TaskWindowIdentity, generation: u64, tag: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = state::generation_prefix(generation)?;
    key.extend([tag, 1]);
    framed(&mut key, EXECUTION_OWNER_SCOPE)?;
    identity.append(&mut key)?;
    Ok(key)
}

/// The task roots for one execution, across attempts and ownership changes.
pub fn execution_roots_range(
    generation: u64,
    execution: &str,
) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    if state::execution_owner_scope(execution)? != EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let mut lower = state::generation_prefix(generation)?;
    lower.extend([ROOT_TAG, 1]);
    framed(&mut lower, EXECUTION_OWNER_SCOPE)?;
    framed(&mut lower, execution.as_bytes())?;
    let upper = state::prefix_upper_bound(&lower)?;
    Ok((lower, upper))
}

/// The only roots allowed to coexist for an exchange are its stage/partition siblings.
pub const SHUFFLE_WINDOW_PREFIX: &[u8] = b"remote-shuffle/v1/";

pub fn shuffle_roots_range(
    generation: u64,
    execution: &str,
) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let (mut prefix, _) = execution_roots_range(generation, execution)?;
    let mut window = SHUFFLE_WINDOW_PREFIX.to_vec();
    window.extend([0; 8]);
    framed(&mut prefix, &window)?;
    prefix.truncate(prefix.len() - 8);
    let upper = state::prefix_upper_bound(&prefix)?;
    Ok((prefix, upper))
}

/// Includes every attempt, even after a predecessor is released.
pub fn task_window_attempts_range(
    generation: u64,
    identity: &TaskWindowIdentity,
) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    identity.validate()?;
    let (mut prefix, _) = execution_roots_range(generation, &identity.execution_id)?;
    framed(&mut prefix, &identity.window_id)?;
    let upper = state::prefix_upper_bound(&prefix)?;
    Ok((prefix, upper))
}

pub fn task_window_root_key(
    generation: u64,
    identity: &TaskWindowIdentity,
) -> Result<Vec<u8>, CodecError> {
    key(identity, generation, ROOT_TAG)
}
pub fn task_window_slot_key(
    generation: u64,
    identity: &TaskWindowIdentity,
    slot_index: u32,
) -> Result<Vec<u8>, CodecError> {
    if slot_index >= MAX_TASK_WINDOW_SLOTS {
        return Err(CodecError::Bounds);
    }
    let mut key = key(identity, generation, SLOT_TAG)?;
    key.extend(slot_index.to_be_bytes());
    Ok(key)
}
pub fn task_window_slots_range(
    generation: u64,
    identity: &TaskWindowIdentity,
) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let low = key(identity, generation, SLOT_TAG)?;
    let high = crate::state::prefix_upper_bound(&low)?;
    Ok((low, high))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskWindowRelativeValue {
    Root(TaskWindowRoot),
    Slot {
        identity: TaskWindowIdentity,
        slot_index: u32,
        slot: TaskWindowSlot,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub value: TaskWindowRelativeValue,
}
pub fn validate_relative_record(
    auxiliary: bool,
    relative: &[u8],
    value: &[u8],
) -> Result<TaskWindowRelativeRecord, CodecError> {
    if auxiliary {
        return Err(CodecError::Kind);
    }
    let mut cursor = Cursor::new(relative);
    let tag = cursor.u8()?;
    if cursor.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    let scope = read_frame(&mut cursor, crate::command::MAX_ID_BYTES)?;
    if scope != EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let identity = TaskWindowIdentity::read(&mut cursor)?;
    let (revision, canonical, value) = match tag {
        ROOT_TAG => {
            let (revision, root) = TaskWindowRoot::decode(value)?;
            if root.identity != identity {
                return Err(CodecError::Inconsistent);
            }
            (
                revision,
                task_window_root_key(1, &identity)?,
                TaskWindowRelativeValue::Root(root),
            )
        }
        SLOT_TAG => {
            let slot_index = cursor.u32()?;
            let (revision, slot) = TaskWindowSlot::decode(value)?;
            if slot.identity != identity || slot.slot_index != slot_index {
                return Err(CodecError::Inconsistent);
            }
            (
                revision,
                task_window_slot_key(1, &identity, slot_index)?,
                TaskWindowRelativeValue::Slot {
                    identity,
                    slot_index,
                    slot,
                },
            )
        }
        _ => return Err(CodecError::Kind),
    };
    cursor.finish()?;
    if canonical.get(9..) != Some(relative) {
        return Err(CodecError::NonCanonical);
    }
    Ok(TaskWindowRelativeRecord {
        scope_id: scope,
        revision,
        value,
    })
}

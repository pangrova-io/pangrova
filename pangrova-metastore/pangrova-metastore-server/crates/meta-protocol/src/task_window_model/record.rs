//! Generation keys, bounded slot scans and canonical relative record checks for snapshot
//! restore.
use super::identity::TaskWindowIdentity;
use super::slot::TaskWindowSlot;
use super::window::TaskWindowRoot;
use super::MAX_TASK_WINDOW_SLOTS;
use crate::codec::{CodecError, Cursor};
use crate::command_model::{framed, read_frame};
use crate::root_directory_model::EXECUTION_OWNER_SCOPE;
use crate::state_model;

const ROOT_TAG: u8 = 61;
const SLOT_TAG: u8 = 62;

fn key(identity: &TaskWindowIdentity, generation: u64, tag: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = state_model::generation_prefix(generation)?;
    key.extend([tag, 1]);
    framed(&mut key, EXECUTION_OWNER_SCOPE)?;
    identity.append(&mut key)?;
    Ok(key)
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
    let high = crate::state_model::prefix_upper_bound(&low)?;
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
    let scope = read_frame(&mut cursor, crate::command_model::MAX_ID_BYTES)?;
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

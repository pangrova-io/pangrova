//! Disjoint completion intervals and the contiguous confirmed frontier.
use super::{MAX_TASK_WINDOW_INTERVALS, MAX_TASK_WINDOW_SLOTS};
use crate::codec::CodecError;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowInterval {
    pub start: u32,
    pub end: u32,
}
impl TaskWindowInterval {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.start > self.end || self.end >= MAX_TASK_WINDOW_SLOTS {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}

/// Bounded 64-slot coverage bitmap. The confirmed frontier is never derived
/// from a maximum ID/count: it is the strict contiguous prefix from index 0.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowCoverage {
    pub bits: u64,
}
impl TaskWindowCoverage {
    pub const EMPTY: Self = Self { bits: 0 };

    // Validate the width before shifting, including the full 64-slot window.
    fn mask(width: u32) -> Option<u64> {
        if !(1..=MAX_TASK_WINDOW_SLOTS).contains(&width) {
            return None;
        }
        Some(u64::MAX >> (u64::BITS - width))
    }
    pub fn validate(&self, expected_slots: u32) -> Result<(), CodecError> {
        let mask = Self::mask(expected_slots).ok_or(CodecError::Bounds)?;
        if self.bits & !mask != 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn contains(&self, slot_index: u32) -> bool {
        slot_index < MAX_TASK_WINDOW_SLOTS && self.bits & (1u64 << slot_index) != 0
    }
    pub fn frontier(&self, expected_slots: u32) -> u32 {
        let Some(mask) = Self::mask(expected_slots) else {
            return 0;
        };
        let missing = (!self.bits) & mask;
        if missing == 0 {
            expected_slots
        } else {
            missing.trailing_zeros().min(expected_slots)
        }
    }
    pub fn is_complete(&self, expected_slots: u32) -> bool {
        Self::mask(expected_slots) == Some(self.bits)
    }
    pub fn from_intervals(intervals: &[TaskWindowInterval]) -> Result<Self, CodecError> {
        if intervals.len() > MAX_TASK_WINDOW_INTERVALS {
            return Err(CodecError::Bounds);
        }
        let mut bits = 0u64;
        let mut previous_end: Option<u32> = None;
        for interval in intervals {
            interval.validate()?;
            if previous_end.is_some_and(|end| interval.start <= end) {
                return Err(CodecError::NonCanonical);
            }
            let width = interval.end - interval.start + 1;
            bits |= Self::mask(width).ok_or(CodecError::Bounds)? << interval.start;
            previous_end = Some(interval.end);
        }
        Ok(Self { bits })
    }
    pub fn union_checked(&self, other: Self) -> Result<Self, CodecError> {
        if self.bits & other.bits != 0 {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            bits: self.bits | other.bits,
        })
    }
    pub fn intervals(&self, expected_slots: u32) -> Result<Vec<TaskWindowInterval>, CodecError> {
        self.validate(expected_slots)?;
        let mut out = Vec::new();
        let mut index = 0u32;
        while index < expected_slots {
            if !self.contains(index) {
                index += 1;
                continue;
            }
            let start = index;
            while index + 1 < expected_slots && self.contains(index + 1) {
                index += 1;
            }
            out.push(TaskWindowInterval { start, end: index });
            index += 1;
        }
        Ok(out)
    }
}

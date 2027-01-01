// SPDX-License-Identifier: Apache-2.0
//! A bounded private maintenance discovery is not an execution or lease grant.
use super::*;
use crate::{
    coordinator::{CoordinatorFence, append_fence},
    source::{query::ScheduledMaterialization, session::SqlOwner},
};
pub const MAX_MATERIALIZATION_SCHEDULE_PAGE: u32 = 32;
pub const MAX_SCHEDULE_CURSOR: usize = 2048;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializationScheduleQuery {
    pub holder: CoordinatorFence,
    pub epoch: i64,
    pub after: Option<Vec<u8>>,
    pub limit: u32,
    pub collect_garbage: bool,
}

impl MaterializationScheduleQuery {
    pub fn validate(&self) -> Result<(), CodecError> {
        append_fence(&self.holder, &mut Vec::new())?;
        if self.epoch <= 0
            || !(1..=MAX_MATERIALIZATION_SCHEDULE_PAGE).contains(&self.limit)
            || self
                .after
                .as_ref()
                .is_some_and(|v| v.is_empty() || v.len() > MAX_SCHEDULE_CURSOR)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}

pub fn materialization_schedules_prefix(g: u64) -> Result<Vec<u8>, CodecError> {
    prefix(g, schedule::SCHEDULE)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializationDue {
    pub owner: SqlOwner,
    pub name: TableIdentity,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub dynamic_table: bool,
    pub run: ScheduledMaterialization,
    pub target_lag_ms: u64,
}

#[derive(Clone, Debug)]
pub struct MaterializationSchedulePage {
    pub last_visited: Option<Vec<u8>>,
    pub complete: bool,
    pub rows: Vec<MaterializationDue>,
    pub gc_rows: Vec<Vec<u8>>,
    pub authorization_revision: u64,
    pub valid_through: InstantValue,
}

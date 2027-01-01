// SPDX-License-Identifier: Apache-2.0
//! Bound the maintenance window by its *persisted* SQL admission and current table policy.
//! Passing this filter is never sufficient authority to retire a version or issue I/O.
use super::{CodecError, InstantValue, Origin};
use crate::source::{
    maintenance::{Policy, Run},
    publication::SourceHead,
};

const EXPIRE: u8 = 4;
const MICROS_PER_DAY: u64 = 86_400_000_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Window {
    pub dry: bool,
    sql_count: u64,
    sql_cutoff_ms: i64,
    table: String,
}

impl Window {
    pub fn for_run(run: &Run, coordinator: &str) -> Result<Self, CodecError> {
        let table = run.detail("retention_arg0");
        let (schema, name) = table.split_once('.').ok_or(CodecError::Inconsistent)?;
        let count = run
            .detail("retention_arg1")
            .parse::<u64>()
            .map_err(|_| CodecError::Bounds)?;
        let cutoff = run
            .detail("retention_arg2")
            .parse::<i64>()
            .map_err(|_| CodecError::Bounds)?;
        let dry = if run.detail("retention_arg3").eq_ignore_ascii_case("true") {
            true
        } else if run.detail("retention_arg3").eq_ignore_ascii_case("false") {
            false
        } else {
            return Err(CodecError::Inconsistent);
        };
        if run.operation != EXPIRE
            || run.worker
            || run.terminal.is_some()
            || run.tenant.is_empty()
            || run.actor.is_empty()
            || coordinator.is_empty()
            || run.epoch <= 0
            || run.before.is_empty()
            || run.detail("lease_holder")
                != format!(
                    "{}:{}",
                    coordinator,
                    crate::source::compaction::uuid(&run.run)
                )
            || run.detail("maintenance_tenant") != run.tenant
            || run.started <= 0
            || run.run == [0; 16]
            || run.table == [0; 16]
            || schema.is_empty()
            || name.is_empty()
            || name.contains('.')
            || !(1..=i64::MAX as u64).contains(&count)
            || run
                .details
                .keys()
                .filter(|k| k.starts_with("retention_arg"))
                .count()
                != 4
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            dry,
            sql_count: count,
            sql_cutoff_ms: cutoff,
            table: table.to_owned(),
        })
    }

    /// Only reached after the caller selected the actual managed source and current table control.
    /// Use the physical source UUID for the version receipt, and the *control* UUID for policy.
    pub fn protects(
        &self,
        run: &Run,
        head: &SourceHead,
        origin: &Origin,
        policy: Option<&Policy>,
        now: InstantValue,
    ) -> Result<bool, CodecError> {
        let source = &head.source;
        origin.accepted_at.validate()?;
        now.validate()?;
        if head
            .accepted
            .as_ref()
            .is_none_or(|r| r.version != head.version)
            || head.ordinary.is_some()
            || !source.dataset_uri.starts_with("s3://")
            || origin.table != source.table_uuid()?
            || origin.version == 0
            || origin.version > head.version
            || origin.accepted_at > now
            || run.tenant != source.table.tenant
            || self.table != format!("{}.{}", source.table.schema, source.table.table)
            || run.before
                != format!(
                    "{}:{}:{}",
                    source.table_id, head.version, head.head_revision
                )
        {
            return Err(CodecError::Inconsistent);
        }
        let (keep, age) = match policy {
            Some(p)
                if p.table == run.table
                    && p.enabled & (1 << EXPIRE) != 0
                    && p.retain > 0
                    && p.retention >= MICROS_PER_DAY =>
            {
                (p.retain, p.retention)
            }
            Some(_) => return Err(CodecError::Inconsistent),
            None => (10, 7 * MICROS_PER_DAY),
        };
        // Compare exact nanos: rounding an acceptance near the cutoff may retire it early.
        let ns = |v: InstantValue| i128::from(v.epoch_second) * 1_000_000_000 + i128::from(v.nano);
        let cutoff =
            (i128::from(self.sql_cutoff_ms) * 1_000_000).min(ns(now) - i128::from(age) * 1000);
        Ok(head.version - origin.version < self.sql_count.max(keep)
            || ns(origin.accepted_at) >= cutoff)
    }
}

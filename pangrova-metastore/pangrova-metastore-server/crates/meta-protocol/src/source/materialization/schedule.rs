// SPDX-License-Identifier: Apache-2.0
//! Durable schedule facts and transitions. A timer merely wakes a verified
//! maintenance holder; only this record can grant a particular occurrence.
use super::*;
use sha2::{Digest, Sha256};

pub(super) const SCHEDULE: u8 = 18;
pub const MAX_LAG_MS: u64 = 365 * 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchedulePhase {
    Disabled,
    AwaitingPublication,
    Active,
    Suspended,
    PolicySuspended,
    Retired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScheduleTerm {
    pub epoch: u64,
    pub holder_generation: u64,
    pub holder_token: u64,
    pub expires_at: InstantValue,
}
impl ScheduleTerm {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for value in [self.epoch, self.holder_generation, self.holder_token] {
            positive(value)?;
            p.extend(value.to_be_bytes());
        }
        self.expires_at.validate_micros()?;
        self.expires_at.append(p);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            epoch: r.u64()?,
            holder_generation: r.u64()?,
            holder_token: r.u64()?,
            expires_at: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleLease {
    pub term: ScheduleTerm,
    pub occurrence: InstantValue,
    pub occurrence_sha256: [u8; 32],
    pub original_generation: [u8; 16],
    pub original_object_epoch: u64,
    pub original_definition_revision: u64,
    pub original_schedule_version: u64,
    pub execution_id: String,
    pub expires_at: InstantValue,
    pub revoked: bool,
    pub published_generation: Option<[u8; 16]>,
}
impl ScheduleLease {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.term.append(p)?;
        self.occurrence.validate_micros()?;
        self.occurrence.append(p);
        require_hash(&self.occurrence_sha256)?;
        p.extend(self.occurrence_sha256);
        if self.original_generation == [0; 16] {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.original_generation);
        positive(self.original_definition_revision)?;
        positive(self.original_schedule_version)?;
        p.extend(self.original_object_epoch.to_be_bytes());
        p.extend(self.original_definition_revision.to_be_bytes());
        p.extend(self.original_schedule_version.to_be_bytes());
        if crate::state::execution_owner_scope(&self.execution_id)?
            != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, self.execution_id.as_bytes())?;
        self.expires_at.validate_micros()?;
        if self.occurrence >= self.expires_at || self.expires_at > self.term.expires_at {
            return Err(CodecError::Inconsistent);
        }
        self.expires_at.append(p);
        p.push(u8::from(self.revoked));
        optional_id(p, self.published_generation)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            term: ScheduleTerm::read(r)?,
            occurrence: InstantValue::read(r)?,
            occurrence_sha256: crate::source::session::hash(r)?,
            original_generation: id(r)?,
            original_object_epoch: r.u64()?,
            original_definition_revision: r.u64()?,
            original_schedule_version: r.u64()?,
            execution_id: String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::Utf8)?,
            expires_at: InstantValue::read(r)?,
            revoked: flag(r)?,
            published_generation: read_optional_id(r)?,
        })
    }
}

/// Supplied only after the original journal's terminal event and all of its
/// provider/task/reader windows have positively drained.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleTerminal {
    pub execution_id: String,
    pub terminal_event: [u8; 16],
    pub terminal_revision: u64,
    pub settled_at: InstantValue,
}
impl ScheduleTerminal {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.terminal_event == [0; 16]
            || crate::state::execution_owner_scope(&self.execution_id)?
                != crate::root::directory::EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        positive(self.terminal_revision)?;
        self.settled_at.validate_micros()?;
        framed(p, self.execution_id.as_bytes())?;
        p.extend(self.terminal_event);
        p.extend(self.terminal_revision.to_be_bytes());
        self.settled_at.append(p);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            execution_id: String::from_utf8(read_frame(r, 128)?).map_err(|_| CodecError::Utf8)?,
            terminal_event: id(r)?,
            terminal_revision: r.u64()?,
            settled_at: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleRecord {
    pub name: TableIdentity,
    pub catalog_incarnation: String,
    pub incarnation: [u8; 16],
    pub definition_revision: u64,
    pub object_epoch: u64,
    pub generation: Option<[u8; 16]>,
    pub target_lag_ms: Option<u64>,
    pub created: InstantValue,
    pub last_success: Option<InstantValue>,
    pub next_due: Option<InstantValue>,
    pub phase: SchedulePhase,
    pub consecutive_failures: u32,
    pub version: u64,
    /// A revoked or expired lease still blocks a competing claim until terminal drain.
    pub lease: Option<ScheduleLease>,
    pub last_terminal: Option<ScheduleTerminal>,
}

impl ScheduleRecord {
    pub fn define(
        name: TableIdentity,
        catalog_incarnation: String,
        incarnation: [u8; 16],
        definition_revision: u64,
        lag: Option<u64>,
        created: InstantValue,
    ) -> Result<Self, CodecError> {
        let value = Self {
            name,
            catalog_incarnation,
            incarnation,
            definition_revision,
            object_epoch: 0,
            generation: None,
            target_lag_ms: lag,
            created,
            last_success: None,
            next_due: None,
            phase: if lag.is_some() {
                SchedulePhase::AwaitingPublication
            } else {
                SchedulePhase::Disabled
            },
            consecutive_failures: 0,
            version: 0,
            lease: None,
            last_terminal: None,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        schedule_key(g, &self.name.tenant, &self.incarnation)
    }

    /// Same window under a new holder has the same original business occurrence.
    /// The existing Java ScheduleClaim derives its stable command ID from this
    /// exact logical object/incarnation/due tuple.
    pub fn occurrence(&self) -> Result<[u8; 32], CodecError> {
        let due = self.next_due.ok_or(CodecError::Inconsistent)?;
        let mut p = b"PANGROVA-META-MATERIALIZATION-OCCURRENCE-V17\0".to_vec();
        self.name.append(&mut p)?;
        p.extend(self.incarnation);
        due.append(&mut p);
        Ok(Sha256::digest(p).into())
    }

    pub fn claim(
        &self,
        expected_version: u64,
        term: ScheduleTerm,
        execution_id: String,
        now: InstantValue,
        expires_at: InstantValue,
    ) -> Result<Self, CodecError> {
        if self.version != expected_version
            || self.phase != SchedulePhase::Active
            || self.lease.is_some()
            || self.next_due.is_none_or(|due| due > now)
            || expires_at <= now
            || expires_at > term.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.clone();
        next.version = next.version.checked_add(1).ok_or(CodecError::Bounds)?;
        next.lease = Some(ScheduleLease {
            term,
            occurrence: self.next_due.unwrap(),
            occurrence_sha256: self.occurrence()?,
            original_generation: self.generation.ok_or(CodecError::Inconsistent)?,
            original_object_epoch: self.object_epoch,
            original_definition_revision: self.definition_revision,
            original_schedule_version: next.version,
            execution_id,
            expires_at,
            revoked: false,
            published_generation: None,
        });
        next.validate()?;
        Ok(next)
    }

    /// Native publication supplies the actual immutable generation and its
    /// committed publication time. A scheduled lease remains held until terminal
    /// drain; success is never inferred merely from its starting.
    pub fn publication(
        &self,
        expected_epoch: u64,
        generation: [u8; 16],
        publication: InstantValue,
        lease: Option<&ScheduleLease>,
    ) -> Result<Self, CodecError> {
        if self.object_epoch != expected_epoch
            || generation == [0; 16]
            || self.generation == Some(generation)
            || publication < self.created
            || self.last_success.is_some_and(|old| publication < old)
            || matches!(
                self.phase,
                SchedulePhase::Suspended | SchedulePhase::Retired
            )
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(expected) = lease {
            if self.lease.as_ref() != Some(expected)
                || expected.revoked
                || expected.expires_at <= publication
                || self.generation != Some(expected.original_generation)
                || expected.original_object_epoch != expected_epoch
                || expected.original_definition_revision != self.definition_revision
                || expected.published_generation.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
        } else if self.lease.is_some() {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.clone();
        next.object_epoch = next.object_epoch.checked_add(1).ok_or(CodecError::Bounds)?;
        next.version = next.version.checked_add(1).ok_or(CodecError::Bounds)?;
        next.generation = Some(generation);
        next.last_success = Some(publication);
        next.consecutive_failures = 0;
        next.next_due = next
            .target_lag_ms
            .map(|lag| plus(publication, lag))
            .transpose()?;
        if next.phase == SchedulePhase::AwaitingPublication {
            next.phase = SchedulePhase::Active;
        }
        if let Some(claim) = &mut next.lease {
            claim.published_generation = Some(generation);
        }
        next.validate()?;
        Ok(next)
    }

    /// Apply ALTER SET TARGET_LAG without changing the generation. Old claims
    /// lose the publish fence but are kept until their positive drain.
    pub fn set_lag(
        &self,
        lag: u64,
        expected_epoch: u64,
        now: InstantValue,
    ) -> Result<Self, CodecError> {
        require_lag(lag)?;
        if self.object_epoch != expected_epoch {
            return Err(CodecError::Inconsistent);
        }
        if self.phase == SchedulePhase::Retired {
            return Err(CodecError::Inconsistent);
        }
        // DDL admission advances object epoch even when schedule values are unchanged.
        if self.target_lag_ms == Some(lag) {
            let next = if self.lease.is_some() {
                self.changed_epoch()?
            } else {
                let mut unchanged = self.clone();
                unchanged.object_epoch = unchanged
                    .object_epoch
                    .checked_add(1)
                    .ok_or(CodecError::Bounds)?;
                unchanged
            };
            next.validate()?;
            return Ok(next);
        }
        let mut next = self.changed_epoch()?;
        next.target_lag_ms = Some(lag);
        if matches!(
            next.phase,
            SchedulePhase::Suspended | SchedulePhase::PolicySuspended
        ) {
            next.next_due = None;
        } else if next.generation.is_none() {
            next.phase = SchedulePhase::AwaitingPublication;
            next.next_due = None;
        } else {
            if next.phase == SchedulePhase::Disabled {
                next.phase = SchedulePhase::Active;
                next.next_due = Some(plus(now, lag)?);
            } else {
                next.next_due = Some(plus(
                    next.last_success.ok_or(CodecError::Inconsistent)?,
                    lag,
                )?);
            }
        }
        next.validate()?;
        Ok(next)
    }

    pub fn suspend(&self, expected_epoch: u64) -> Result<Self, CodecError> {
        if self.object_epoch != expected_epoch
            || matches!(
                self.phase,
                SchedulePhase::Suspended | SchedulePhase::Retired
            )
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.changed_epoch()?;
        next.phase = SchedulePhase::Suspended;
        next.validate()?;
        Ok(next)
    }

    pub fn resume(&self, expected_epoch: u64, due_at: InstantValue) -> Result<Self, CodecError> {
        if self.object_epoch != expected_epoch
            || !matches!(
                self.phase,
                SchedulePhase::Suspended | SchedulePhase::PolicySuspended
            )
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.changed_epoch()?;
        next.phase = if next.target_lag_ms.is_none() {
            SchedulePhase::Disabled
        } else if next.generation.is_none() {
            SchedulePhase::AwaitingPublication
        } else {
            SchedulePhase::Active
        };
        next.next_due = (next.phase == SchedulePhase::Active).then_some(due_at);

        next.validate()?;
        Ok(next)
    }

    pub fn retire(&self, expected_epoch: u64) -> Result<Self, CodecError> {
        if self.object_epoch != expected_epoch || self.phase == SchedulePhase::Retired {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.clone();
        next.version = next.version.checked_add(1).ok_or(CodecError::Bounds)?;
        next.phase = SchedulePhase::Retired;
        next.next_due = None;
        if let Some(lease) = &mut next.lease {
            lease.revoked = true;
        }
        next.validate()?;
        Ok(next)
    }

    fn changed_epoch(&self) -> Result<Self, CodecError> {
        let mut next = self.clone();
        next.object_epoch = next.object_epoch.checked_add(1).ok_or(CodecError::Bounds)?;
        next.version = next.version.checked_add(1).ok_or(CodecError::Bounds)?;
        if let Some(lease) = &mut next.lease {
            lease.revoked = true;
        }
        Ok(next)
    }

    /// Publication and terminal event are separate facts. A lost success
    /// response may be settled idempotently only against the same execution.
    pub fn settle_success(&self, terminal: ScheduleTerminal) -> Result<Self, CodecError> {
        if self.last_terminal.as_ref() == Some(&terminal) {
            return Ok(self.clone());
        }
        let lease = self.terminal_lease(&terminal)?;
        if lease.published_generation.is_none()
            || lease.published_generation != self.generation
            || self.last_success.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        self.finish(terminal)
    }

    /// Failure/defer is selected only after an original terminal event proves
    /// no publication won. Retry interval and failure threshold are the same
    /// bounded configuration used by the business scheduler.
    pub fn settle_failure(
        &self,
        terminal: ScheduleTerminal,
        retry_delay_ms: u64,
        failure_threshold: Option<u32>,
    ) -> Result<Self, CodecError> {
        if self.last_terminal.as_ref() == Some(&terminal) {
            return Ok(self.clone());
        }
        let lease = self.terminal_lease(&terminal)?;
        if lease.published_generation.is_some()
            || lease.revoked
            || self.phase != SchedulePhase::Active
            || failure_threshold == Some(0)
        {
            return Err(CodecError::Inconsistent);
        }
        require_lag(retry_delay_ms)?;
        let mut next = self.finish(terminal.clone())?;
        next.next_due = Some(plus(terminal.settled_at, retry_delay_ms)?);
        if let Some(threshold) = failure_threshold {
            next.consecutive_failures = next
                .consecutive_failures
                .checked_add(1)
                .ok_or(CodecError::Bounds)?;
            if next.consecutive_failures >= threshold {
                next.phase = SchedulePhase::PolicySuspended;
            }
        }
        next.validate()?;
        Ok(next)
    }

    /// A management action can revoke a lease; lease expiry alone cannot.
    /// This removes only an original terminal-drained lease and never
    /// attributes a success to an uncommitted generation.
    pub fn settle_revoked(&self, terminal: ScheduleTerminal) -> Result<Self, CodecError> {
        if self.last_terminal.as_ref() == Some(&terminal) {
            return Ok(self.clone());
        }
        let lease = self.terminal_lease(&terminal)?;
        if !lease.revoked && terminal.settled_at < lease.expires_at {
            return Err(CodecError::Inconsistent);
        }
        let occurrence = lease.occurrence;
        let settled_at = terminal.settled_at;
        let mut next = self.finish(terminal)?;
        if next.phase == SchedulePhase::Active && next.next_due == Some(occurrence) {
            // A terminal original query key cannot be reissued as another
            // occurrence, even for a concurrent no-op target-lag DDL.
            let distinct = next_micro(occurrence)?;
            next.next_due = Some(distinct.max(settled_at));
        }
        next.validate()?;
        Ok(next)
    }

    fn terminal_lease(&self, terminal: &ScheduleTerminal) -> Result<&ScheduleLease, CodecError> {
        terminal.append(&mut Vec::new())?;
        let lease = self.lease.as_ref().ok_or(CodecError::Inconsistent)?;
        if lease.execution_id != terminal.execution_id
            || terminal.settled_at < lease.occurrence
            || self
                .last_success
                .is_some_and(|at| lease.published_generation.is_some() && terminal.settled_at < at)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(lease)
    }

    fn finish(&self, terminal: ScheduleTerminal) -> Result<Self, CodecError> {
        let mut next = self.clone();
        next.version = next.version.checked_add(1).ok_or(CodecError::Bounds)?;
        next.lease = None;
        next.last_terminal = Some(terminal);
        next.validate()?;
        Ok(next)
    }

    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())
    }

    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.name.append(p)?;
        identifier(&self.catalog_incarnation)?;
        framed(p, self.catalog_incarnation.as_bytes())?;
        if self.incarnation == [0; 16]
            || self.generation.is_some() != self.last_success.is_some()
            || self.last_success.is_some_and(|at| at < self.created)
            || self.version > i64::MAX as u64
            || self.object_epoch > i64::MAX as u64
        {
            return Err(CodecError::Inconsistent);
        }
        positive(self.definition_revision)?;
        p.extend(self.incarnation);
        p.extend(self.definition_revision.to_be_bytes());
        p.extend(self.object_epoch.to_be_bytes());
        optional_id(p, self.generation)?;
        match self.target_lag_ms {
            None => p.push(0),
            Some(lag) => {
                require_lag(lag)?;
                p.push(1);
                p.extend(lag.to_be_bytes());
            }
        }
        self.created.validate_micros()?;
        self.created.append(p);
        optional_time(p, self.last_success)?;
        optional_time(p, self.next_due)?;
        let phase = match self.phase {
            SchedulePhase::Disabled if self.target_lag_ms.is_none() && self.next_due.is_none() => 1,
            SchedulePhase::AwaitingPublication
                if self.target_lag_ms.is_some()
                    && self.generation.is_none()
                    && self.next_due.is_none() =>
            {
                2
            }
            SchedulePhase::Active
                if self.target_lag_ms.is_some()
                    && self.generation.is_some()
                    && self.next_due.is_some() =>
            {
                3
            }
            SchedulePhase::Suspended => 4,
            SchedulePhase::Retired if self.next_due.is_none() => 5,
            SchedulePhase::PolicySuspended
                if self.target_lag_ms.is_some() && self.generation.is_some() =>
            {
                6
            }
            _ => return Err(CodecError::Inconsistent),
        };
        p.push(phase);
        p.extend(self.consecutive_failures.to_be_bytes());
        p.extend(self.version.to_be_bytes());
        match &self.lease {
            None => p.push(0),
            Some(lease) => {
                if !lease.revoked
                    && (self.phase != SchedulePhase::Active
                        || lease.original_definition_revision != self.definition_revision
                        || lease.original_schedule_version > self.version
                        || lease.published_generation.is_none()
                            && self.generation != Some(lease.original_generation)
                        || lease.published_generation.is_some()
                            && lease.published_generation != self.generation)
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                lease.append(p)?;
            }
        }
        match &self.last_terminal {
            None => p.push(0),
            Some(terminal) => {
                p.push(1);
                terminal.append(p)?;
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            name: TableIdentity::read(r)?,
            catalog_incarnation: string(r)?,
            incarnation: id(r)?,
            definition_revision: r.u64()?,
            object_epoch: r.u64()?,
            generation: read_optional_id(r)?,
            target_lag_ms: if flag(r)? { Some(r.u64()?) } else { None },
            created: InstantValue::read(r)?,
            last_success: read_optional_time(r)?,
            next_due: read_optional_time(r)?,
            phase: match r.u8()? {
                1 => SchedulePhase::Disabled,
                2 => SchedulePhase::AwaitingPublication,
                3 => SchedulePhase::Active,
                4 => SchedulePhase::Suspended,
                5 => SchedulePhase::Retired,
                6 => SchedulePhase::PolicySuspended,
                _ => return Err(CodecError::Kind),
            },
            consecutive_failures: r.u32()?,
            version: r.u64()?,
            lease: if flag(r)? {
                Some(ScheduleLease::read(r)?)
            } else {
                None
            },
            last_terminal: if flag(r)? {
                Some(ScheduleTerminal::read(r)?)
            } else {
                None
            },
        };
        value.validate()?;
        Ok(value)
    }
}
fn positive(value: u64) -> Result<(), CodecError> {
    if value == 0 || value > i64::MAX as u64 {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
pub fn schedule_key(g: u64, tenant: &str, incarnation: &[u8; 16]) -> Result<Vec<u8>, CodecError> {
    if *incarnation == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = scoped(g, SCHEDULE, tenant)?;
    key.extend(incarnation);
    Ok(key)
}
pub fn schedule_prefix(g: u64, tenant: &str) -> Result<Vec<u8>, CodecError> {
    scoped(g, SCHEDULE, tenant)
}
fn require_lag(lag: u64) -> Result<(), CodecError> {
    if !(1..=MAX_LAG_MS).contains(&lag) {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
fn next_micro(at: InstantValue) -> Result<InstantValue, CodecError> {
    at.validate_micros()?;
    let n = at.nano + 1000;
    let value = InstantValue {
        epoch_second: at
            .epoch_second
            .checked_add(i64::from(n >= 1_000_000_000))
            .ok_or(CodecError::Bounds)?,
        nano: n % 1_000_000_000,
    };
    value.validate_micros()?;
    Ok(value)
}

fn plus(at: InstantValue, lag: u64) -> Result<InstantValue, CodecError> {
    require_lag(lag)?;
    crate::state::plus_millis(at, lag as i64)
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
fn optional_id(p: &mut Vec<u8>, value: Option<[u8; 16]>) -> Result<(), CodecError> {
    match value {
        None => p.push(0),
        Some(id) => {
            if id == [0; 16] {
                return Err(CodecError::Inconsistent);
            }
            p.push(1);
            p.extend(id);
        }
    }
    Ok(())
}
fn read_optional_id(r: &mut Cursor<'_>) -> Result<Option<[u8; 16]>, CodecError> {
    Ok(if flag(r)? { Some(id(r)?) } else { None })
}
fn optional_time(p: &mut Vec<u8>, value: Option<InstantValue>) -> Result<(), CodecError> {
    match value {
        None => p.push(0),
        Some(at) => {
            at.validate_micros()?;
            p.push(1);
            at.append(p);
        }
    }
    Ok(())
}
fn read_optional_time(r: &mut Cursor<'_>) -> Result<Option<InstantValue>, CodecError> {
    Ok(if flag(r)? {
        Some(InstantValue::read(r)?)
    } else {
        None
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn at(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 0,
        }
    }
    fn scheduled() -> ScheduleRecord {
        ScheduleRecord::define(
            TableIdentity {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                schema: "default".into(),
                table: "mv".into(),
            },
            "lake-1".into(),
            [1; 16],
            1,
            Some(10000),
            at(1),
        )
        .unwrap()
    }
    fn term() -> ScheduleTerm {
        ScheduleTerm {
            epoch: 7,
            holder_generation: 3,
            holder_token: 8,
            expires_at: at(100),
        }
    }
    fn terminal(execution: &str, at: InstantValue) -> ScheduleTerminal {
        ScheduleTerminal {
            execution_id: execution.into(),
            terminal_event: [9; 16],
            terminal_revision: 40,
            settled_at: at,
        }
    }
    #[test]
    fn publication_creates_due_window_and_success_keeps_claim_until_terminal() {
        let pending = scheduled();
        assert!(
            pending
                .claim(0, term(), "schedule".into(), at(11), at(30))
                .is_err()
        );
        let first = pending.publication(0, [2; 16], at(2), None).unwrap();
        assert_eq!(first.next_due, Some(at(12)));
        assert!(
            first
                .claim(1, term(), "schedule".into(), at(11), at(30))
                .is_err()
        );
        let claim = first
            .claim(1, term(), "schedule".into(), at(12), at(30))
            .unwrap();
        let published = claim
            .publication(1, [3; 16], at(15), claim.lease.as_ref())
            .unwrap();
        assert_eq!(published.next_due, Some(at(25)));
        assert!(
            published
                .claim(published.version, term(), "other".into(), at(31), at(50))
                .is_err()
        );
        let done = published
            .settle_success(terminal("schedule", at(16)))
            .unwrap();
        assert_eq!(done.generation, Some([3; 16]));
        assert_eq!(done.next_due, Some(at(25)));
        assert!(done.lease.is_none());
        assert_eq!(
            done.settle_success(terminal("schedule", at(16))).unwrap(),
            done
        );
        let mut body = Vec::new();
        done.append(&mut body).unwrap();
        let mut r = Cursor::new(&body);
        assert_eq!(ScheduleRecord::read(&mut r).unwrap(), done);
        r.finish().unwrap();
    }

    #[test]
    fn set_lag_and_expiry_do_not_release_a_live_or_uncertain_original_claim() {
        let first = scheduled().publication(0, [2; 16], at(2), None).unwrap();
        let claimed = first
            .claim(1, term(), "schedule".into(), at(12), at(30))
            .unwrap();
        assert!(
            claimed
                .claim(claimed.version, term(), "other".into(), at(31), at(50))
                .is_err()
        );
        let changed = claimed.set_lag(5000, 1, at(13)).unwrap();
        assert_eq!(changed.next_due, Some(at(7)));
        assert_eq!(changed.generation, Some([2; 16]));
        assert!(changed.lease.as_ref().unwrap().revoked);
        assert!(
            changed
                .publication(2, [3; 16], at(14), claimed.lease.as_ref())
                .is_err()
        );
        assert!(
            changed
                .claim(changed.version, term(), "other".into(), at(31), at(50))
                .is_err()
        );
        let settled = changed
            .settle_revoked(terminal("schedule", at(31)))
            .unwrap();
        assert!(
            settled
                .claim(settled.version, term(), "other".into(), at(31), at(50))
                .is_ok()
        );
    }

    #[test]
    fn failure_and_defer_preserve_the_original_generation_and_distinguish_failure_threshold() {
        let first = scheduled().publication(0, [2; 16], at(2), None).unwrap();
        let claimed = first
            .claim(1, term(), "schedule".into(), at(12), at(30))
            .unwrap();
        let deferred = claimed
            .settle_failure(terminal("schedule", at(14)), 2000, None)
            .unwrap();
        assert_eq!(deferred.next_due, Some(at(16)));
        assert_eq!(deferred.consecutive_failures, 0);
        let next = deferred
            .claim(deferred.version, term(), "second".into(), at(16), at(31))
            .unwrap();
        let failed = next
            .settle_failure(terminal("second", at(17)), 3000, Some(1))
            .unwrap();
        assert_eq!(failed.phase, SchedulePhase::PolicySuspended);
        assert_eq!(failed.generation, Some([2; 16]));
        assert_eq!(failed.last_success, Some(at(2)));
        assert!(
            failed
                .claim(failed.version, term(), "third".into(), at(25), at(40))
                .is_err()
        );
    }
    #[test]
    fn revoked_same_due_window_gets_distinct_original_query_after_terminal() {
        let active = scheduled().publication(0, [2; 16], at(2), None).unwrap();
        let claim = active
            .claim(active.version, term(), "old".into(), at(12), at(30))
            .unwrap();
        let changed = claim.set_lag(10000, claim.object_epoch, at(12)).unwrap();
        assert_eq!(changed.next_due, Some(at(12)));
        let old_key = changed.occurrence().unwrap();
        let settled = changed.settle_revoked(terminal("old", at(12))).unwrap();
        assert!(settled.next_due.unwrap() > at(12));
        assert_ne!(settled.occurrence().unwrap(), old_key);
        assert_eq!(settled.generation, Some([2; 16]));
    }
}

// SPDX-License-Identifier: Apache-2.0
//! A separate durable, non-repeatable grant for each private Iceberg metadata
//! revision. A membership archive is not a deletion grant for its members.
use super::*;
use crate::{
    coordinator::{CoordinatorFence, append_fence, read_fence},
    index::Hash,
    managed::{
        format::{IcebergHead, MAX_NATIVE_METADATA_BYTES},
        iceberg::ManagedIcebergTable,
    },
    object::ObjectProvider,
    root::directory::RootActorRole,
    source::{publication::hex, session::hash},
};
use sha2::{Digest, Sha256};

pub(super) const COLLECTION: u8 = 32;
const MAX_PLAN: usize = 16384;
const DAY_MS: u64 = 86_400_000;
/// An interval hold and a logical source hold both identify their private
/// physical table by the immutable generation. Other source tables are unrelated.
pub fn held_generation(row: &RetainedSourceUse) -> Result<Option<[u8; 16]>, CodecError> {
    if row.source.schema != CANDIDATE_SCHEMA {
        return Ok(None);
    }
    let suffix = row
        .source
        .table
        .strip_prefix(CANDIDATE_PREFIX)
        .ok_or(CodecError::Inconsistent)?;
    let id = u128::from_str_radix(suffix, 16).map_err(|_| CodecError::Inconsistent)?;
    if id == 0
        || format!("{id:032x}") != suffix
        || row
            .logical
            .as_ref()
            .is_some_and(|v| v.generation != id.to_be_bytes())
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(Some(id.to_be_bytes()))
}

pub fn deferrals_prefix(g: u64) -> Result<Vec<u8>, CodecError> {
    prefix(g, DEFERRAL)
}
pub fn collection_key(g: u64, id: [u8; 16], role: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(g, COLLECTION)?;
    key.extend(id);
    key.push(role);
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Plan {
    pub generation: [u8; 16],
    pub role: u8,
    pub incarnation: [u8; 16],
    pub tenant: String,
    pub deferred: InstantValue,
    pub revision: u64,
    bytes: Vec<u8>,
}
impl Plan {
    pub fn original(
        g: u64,
        revision: u64,
        entry: &Deferral,
        capture: &Capture,
        table: &ManagedIcebergTable,
        head: &IcebergHead,
        role: u8,
    ) -> Result<Self, CodecError> {
        let fact = &entry.fact;
        let id = &capture.declaration.identity;
        let execution = &capture.refresh.request.owner.execution_id;
        let identity = &head.identity;
        let suffix = format!(
            "/__pangrova_materializations/{}/{}",
            hex(&Sha256::digest(id.name.tenant.as_bytes()).into()),
            hex(&Sha256::digest(execution.as_bytes()).into())
        );
        if !capture.matches_table(table)
            || fact.object.name != id.name
            || fact.object.incarnation != id.incarnation
            || fact.object.catalog_incarnation != id.catalog_incarnation
            || fact.generation_id != capture.refresh.generation()
            || capture.applied.index >= revision
            || !table.location.starts_with("s3://")
            || !table.location.ends_with(&suffix)
            || identity.table_root != table.location
            || identity.table_uuid != capture.table_uuid
            || identity.table != table.table_identity()
            || identity.deployment_revision != id.catalog_revision
            || identity.deployment_incarnation != id.catalog_incarnation
            || head.head_revision != table.head_revision
            || head
                .accepted
                .as_ref()
                .is_some_and(|v| v.fingerprint != capture.commit_fingerprint)
            || head.previous_metadata.as_ref() == Some(&head.metadata)
        {
            return Err(CodecError::Inconsistent);
        }
        ReaderGeneration::select(capture, table, head)?;
        let mut b = b"MGC1".to_vec();
        for name in [&id.name.tenant, &id.name.catalog, &id.catalog_incarnation] {
            framed(&mut b, name.as_bytes())?;
        }
        b.extend(id.catalog_revision.to_be_bytes());
        framed(&mut b, id.name.schema.as_bytes())?;
        framed(&mut b, id.name.table.as_bytes())?;
        b.extend(id.incarnation);
        b.extend(fact.generation_id);
        b.extend(table.table_uuid);
        framed(&mut b, execution.as_bytes())?;
        framed(&mut b, table.location.as_bytes())?;
        b.extend(revision.to_be_bytes());
        fact.time.created.append(&mut b);
        b.extend(1u16.to_be_bytes());
        let before = table
            .previous_metadata_location
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let seed = head
            .previous_metadata
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let prefix = format!("{}/metadata/", table.location);
        if seed != &capture.refresh.metadata {
            return Err(CodecError::Inconsistent);
        }
        let (uri, object) = match role {
            1 => (before, seed),
            2 => (&table.metadata_location, &head.metadata),
            _ => return Err(CodecError::Kind),
        };
        {
            if object.provider != ObjectProvider::S3
                || !uri.starts_with(&prefix)
                || identity.object_uri(object, MAX_NATIVE_METADATA_BYTES)? != *uri
                || seed.scope_sha256 != head.metadata.scope_sha256
                || seed.object_key == head.metadata.object_key
            {
                return Err(CodecError::Inconsistent);
            }
            b.push(role);
            framed(&mut b, uri.as_bytes())?;
            object.append(&mut b, MAX_NATIVE_METADATA_BYTES)?;
        }
        let result = Self::parse(b)?;
        if result.deferral_key(g)? != entry.key(g)? {
            return Err(CodecError::Inconsistent);
        }
        Ok(result)
    }
    fn parse(bytes: Vec<u8>) -> Result<Self, CodecError> {
        if bytes.len() > MAX_PLAN {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(&bytes);
        if r.take(4)? != b"MGC1" {
            return Err(CodecError::Kind);
        }
        let tenant = string(&mut r)?;
        string(&mut r)?;
        string(&mut r)?;
        r.u64()?;
        string(&mut r)?;
        string(&mut r)?;
        let incarnation = id(&mut r)?;
        let generation = id(&mut r)?;
        id(&mut r)?;
        read_frame(&mut r, 1024)?;
        read_frame(&mut r, 4096)?;
        let revision = r.u64()?;
        let deferred = InstantValue::read(&mut r)?;
        if revision == 0 || r.u16()? != 1 {
            return Err(CodecError::Inconsistent);
        }
        let role = r.u8()?;
        {
            if !(1..=2).contains(&role) {
                return Err(CodecError::Kind);
            }
            read_frame(&mut r, 4096)?;
            ImmutableObjectRef::read(&mut r, MAX_NATIVE_METADATA_BYTES)?;
        }
        r.finish()?;
        Ok(Self {
            tenant,
            generation,
            role,
            incarnation,
            revision,
            deferred,
            bytes,
        })
    }
    pub fn eligible(&self, now: InstantValue) -> bool {
        self.deferred
            .checked_add_millis(DAY_MS)
            .is_ok_and(|min| now >= min)
    }
    pub fn deferral_key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Ok(history::index::descending(
            Deferral::prefix(g, &self.tenant, self.incarnation)?,
            self.deferred,
            self.generation,
        ))
    }
    pub fn page(&self, entry: Option<&Record>) -> Result<Vec<u8>, CodecError> {
        let mut out = vec![if entry.is_some() { 2 } else { 1 }];
        framed(&mut out, &self.bytes)?;
        if let Some(row) = entry {
            if row.issued.plan != *self || row.finished.is_some() {
                return Err(CodecError::Inconsistent);
            }
            row.grant()?.append(&mut out)?;
        }
        Ok(out)
    }
    fn evidence(&self) -> Hash {
        Sha256::new()
            .chain_update(b"PANGROVA-META-MATERIALIZATION-GC-EVIDENCE-V17\0")
            .chain_update(Sha256::digest(&self.bytes))
            .chain_update([self.role, 1])
            .finalize()
            .into()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Grant {
    operation: Hash,
    revision: u64,
    receipt: Hash,
}
impl Grant {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.operation)?;
        require_hash(&self.receipt)?;
        if self.revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.operation);
        p.extend(self.revision.to_be_bytes());
        p.extend(self.receipt);
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub holder: CoordinatorFence,
    pub epoch: i64,
    pub certificate: Hash,
    pub enrollment: u64,
    pub authorization: u64,
    pub plan: Plan,
    pub ack: Option<Grant>,
}
impl Command {
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.certificate,
            Some(self.enrollment),
        )
    }
    fn action(&self) -> u8 {
        if self.ack.is_some() { 2 } else { 1 }
    }
    fn term(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        append_fence(&self.holder, p)?;
        p.extend(self.epoch.to_be_bytes());
        Ok(())
    }
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        if self.epoch <= 0 || self.enrollment == 0 || self.authorization == 0 {
            return Err(CodecError::Bounds);
        }
        p.push(self.action());
        self.term(p)?;
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        p.extend(self.authorization.to_be_bytes());
        framed(p, &self.plan.bytes)?;
        if let Some(ack) = &self.ack {
            ack.append(p)?;
            p.extend(self.plan.evidence());
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        let holder = read_fence(r)?;
        let epoch = r.u64()? as i64;
        let certificate = hash(r)?;
        let enrollment = r.u64()?;
        let authorization = r.u64()?;
        let plan = Plan::parse(read_frame(r, MAX_PLAN)?)?;
        let ack = match action {
            1 => None,
            2 => {
                let grant = Grant {
                    operation: hash(r)?,
                    revision: r.u64()?,
                    receipt: hash(r)?,
                };
                if hash(r)? != plan.evidence() {
                    return Err(CodecError::Inconsistent);
                }
                Some(grant)
            }
            _ => return Err(CodecError::Kind),
        };
        let result = Self {
            holder,
            epoch,
            certificate,
            enrollment,
            authorization,
            plan,
            ack,
        };
        result.append(&mut Vec::new())?;
        Ok(result)
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-MATERIALIZATION-GC-OP-V17\0".to_vec();
        p.push(self.action());
        p.extend(self.plan.generation);
        p.extend(Sha256::digest(&self.plan.bytes));
        if self.ack.is_some() {
            self.term(&mut p)?;
        }
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-MATERIALIZATION-GC-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub issued: Command,
    pub at: InstantValue,
    pub revision: u64,
    pub finished: Option<(Command, InstantValue)>,
}
impl Record {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        collection_key(g, self.issued.plan.generation, self.issued.plan.role)
    }
    pub fn grant(&self) -> Result<Grant, CodecError> {
        Ok(Grant {
            operation: self
                .issued
                .operation_id()?
                .try_into()
                .map_err(|_| CodecError::Bounds)?,
            revision: self.revision,
            receipt: self.issued.digest()?,
        })
    }
    pub fn project(&self, fact: &mut history::GcHistory) -> Result<(), CodecError> {
        let plan = &self.issued.plan;
        if fact.generation_id != plan.generation
            || fact.object.incarnation != plan.incarnation
            || fact.object.name.tenant != plan.tenant
            || fact.time.created != plan.deferred
        {
            return Err(CodecError::Inconsistent);
        }
        fact.decision = history::GcDecision::Collect;
        if let Some((_, at)) = &self.finished {
            fact.time.updated = *at;
            if plan.role == 2 {
                fact.state = history::GcState::Applied;
                fact.evidence="Both private Iceberg metadata versions absent; data and shared artifacts retained".into();
            } else {
                fact.evidence =
                    "Private seed metadata absent; final metadata clearance pending".into();
            }
        } else {
            fact.time.updated = self.at;
            fact.evidence =
                "Private Iceberg metadata removal issued; original absence evidence pending".into();
        }
        Ok(())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        if self.issued.ack.is_some()
            || !self.issued.plan.eligible(self.at)
            || self.revision <= self.issued.plan.revision
        {
            return Err(CodecError::Inconsistent);
        }
        self.issued.append(p)?;
        self.at.append(p);
        p.extend(self.revision.to_be_bytes());
        match &self.finished {
            None if self.revision == revision => p.push(0),
            Some((ack, time))
                if revision > self.revision
                    && *time >= self.at
                    && ack.plan == self.issued.plan
                    && ack.ack == Some(self.grant()?) =>
            {
                p.push(1);
                ack.append(p)?;
                time.append(p);
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            issued: Command::read(r)?,
            at: InstantValue::read(r)?,
            revision: r.u64()?,
            finished: match r.u8()? {
                0 => None,
                1 => Some((Command::read(r)?, InstantValue::read(r)?)),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}

#[cfg(test)]
mod tests;

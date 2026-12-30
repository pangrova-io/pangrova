// SPDX-License-Identifier: Apache-2.0
//! Write ahead of the actual connector hold, before the planner enumerates the source splits.
use super::append::{Origin, Pin, Principal};
use super::*;
use crate::managed::iceberg::{
    GeneratedWork, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent,
};
use crate::source::publication::hex;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Prepare {
    pub principal: Principal,
    pub origin: Origin,
    pub definitions: Vec<u8>,
    pub tenant: String,
    pub generation: Hash,
    pub phase: u8,
}
impl Prepare {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.origin.slot()?;
        if self.generation == [0; 32] || !(1..=2).contains(&self.phase) {
            return Err(CodecError::Bounds);
        }
        self.principal.append(p)?;
        text(p, &self.origin.query)?;
        p.extend(self.origin.proposal);
        text(p, &self.origin.target)?;
        blob(p, &self.definitions)?;
        text(p, &self.tenant)?;
        p.extend(self.generation);
        p.push(self.phase);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            principal: Principal::read(r)?,
            origin: Origin {
                query: string(r)?,
                proposal: digest(r)?,
                target: string(r)?,
            },
            definitions: data(r)?,
            tenant: string(r)?,
            generation: digest(r)?,
            phase: r.u8()?,
        })
    }
    pub fn planned(
        &self,
        original: &ManagedIcebergCatalogIntent,
        work: &GeneratedWork,
    ) -> Result<Planned> {
        let ManagedIcebergCatalogAction::CommitTable {
            namespace,
            table,
            permit: Some(permit),
            ..
        } = &original.action
        else {
            return Err(CodecError::Inconsistent);
        };
        let head = &permit
            .generated
            .as_ref()
            .ok_or(CodecError::Inconsistent)?
            .head;
        if self.tenant != work.tenant
            || !self.origin.matches(work)
            || !super::append::roster(&self.definitions, head)?.contains(&self.origin.target)
        {
            return Err(CodecError::Inconsistent);
        }
        let artifact = format!(
            "generated-values-{}",
            hex(&sha256(
                format!(
                    "{}.{namespace}.{table}\0{}",
                    original.catalog,
                    self.origin.target.to_lowercase()
                )
                .as_bytes()
            ))
        );
        let generation = hex(&self.generation);
        let tenant = hex(&sha256(self.tenant.as_bytes()));
        let job = format!(
            "generated-values-build:tenant-{}:{artifact}:generation:{generation}",
            &tenant[..32]
        );
        let mut owner = vec![];
        for value in [
            "generated-value-generation-v1",
            self.tenant.as_str(),
            &artifact,
            &generation,
        ] {
            blob(&mut owner, value.as_bytes())?
        }
        let pin = Pin {
            phase: self.phase,
            origin: self.origin.clone(),
            table: work.table_uuid,
            snapshot: head.snapshot.ok_or(CodecError::Inconsistent)?.0,
            metadata: head.metadata.content_sha256,
            owner: sha256(&owner),
        };
        Ok(Planned {
            work: work.clone(),
            pin,
            job,
        })
    }
}

/// Only a real planning identity is admitted here. It is not a synthetic Generation job, grant or page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Planned {
    pub work: GeneratedWork,
    pub pin: Pin,
    pub job: String,
}
impl Planned {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        let mut key = prefix(g, 14)?;
        text(&mut key, &self.work.tenant)?;
        text(&mut key, &self.pin.origin.slot()?)?;
        Ok(key)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if !self.pin.origin.matches(&self.work)
            || self.pin.table != self.work.table_uuid
            || !(1..=2).contains(&self.pin.phase)
        {
            return Err(CodecError::Inconsistent);
        }
        self.work.append(p)?;
        p.extend(self.pin.canonical()?);
        text(p, &self.job)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            work: GeneratedWork::read(r)?,
            pin: Pin::read(r)?,
            job: string(r)?,
        })
    }
    pub fn cell(&self) -> Result<Cell> {
        let mut bytes = vec![];
        let mut identity = self.clone();
        identity.pin.phase = 1;
        identity.append(&mut bytes)?;
        Ok(Cell {
            binding: Binding {
                tenant: self.work.tenant.clone(),
                job: self.job.clone(),
                digest: sha256(&bytes),
                total: bytes.len() as u32,
            },
            record: Record::Planning(Box::new(self.clone())),
        })
    }
}

// SPDX-License-Identifier: Apache-2.0
//! A Native DROP records the original immutable generation in the DDL transaction.
//! This row does not authorize any provider operation or imply publication or drain.
use super::native::Binding;
use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DropWork {
    pub drop: Intent,
    pub issued: u64,
    pub dropped: u64,
    pub at: InstantValue,
    pub root: [u8; 32],
    pub original: [u8; 32],
    pub job: String,
    /// Present only when this original DROP atomically installed the output-root discovery locator.
    pub discovery_scope: Option<[u8;32]>,
}
impl DropWork {
    pub fn binding_key(g: u64, drop: &Intent) -> Result<Vec<u8>, CodecError> {
        Binding::key_for(
            g,
            &drop.target.tenant,
            &publication::uuid(&drop.index_id),
            &drop.generation.to_string(),
        )
    }
    pub fn from_drop(
        drop: &Intent,
        issued: u64,
        binding: &Binding,
        directory: &Directory,
        dropped: u64,
        at: InstantValue,
    ) -> Result<Self, CodecError> {
        let row = Self {
            drop: drop.clone(),
            issued,
            dropped,
            at,
            root: binding.root,
            original: binding.digest,
            job: binding.job.clone(),
            discovery_scope:None,
        };
        row.append(&mut Vec::new())?;
        if !row.matches(binding, directory) {
            return Err(CodecError::Inconsistent);
        }
        Ok(row)
    }
    pub fn matches(&self, b: &Binding, d: &Directory) -> bool {
        let i = &self.drop;
        let n = &b.declaration;
        self.root == b.root
            && b.root == d.root_sha256
            && self.original == b.digest
            && self.job == b.job
            && i.index_id == n.index_id
            && i.generation == b.generation()
            && i.owner.execution_id != n.owner.execution_id
            && rebuild::Work::physical(&n.target, &i.target)
            && rebuild::Work::physical(&i.target, &d.target)
            && d.revision >= self.dropped
            && d.rows.iter().any(|r| {
                r.identity == i.outcome()
                    && r.updated == self.at
                    && b.definition()
                        .as_ref()
                        .is_some_and(|v| matches!(v.kind, 2 | 11) && v == &r.definition)
            })
    }
    pub fn key_for(g: u64, tenant: &str, id: &build::Id) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([build::TAG, 12]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        field(&mut p, tenant, 256)?;
        id.append(&mut p)?;
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(
            g,
            &self.drop.target.tenant,
            &build::Id {
                index: self.drop.index_id,
                generation: self.drop.generation,
            },
        )
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.drop.definition.is_some()
            || self.drop.native.is_some()
            || self.issued == 0
            || self.issued > self.drop.expected_revision
            || self.drop.expected_revision >= self.dropped
        {
            return Err(CodecError::Inconsistent);
        }
        self.drop.append(p)?;
        p.extend(self.issued.to_be_bytes());
        p.extend(self.dropped.to_be_bytes());
        self.at.validate()?;
        self.at.append(p);
        require_hash(&self.root)?;
        p.extend(self.root);
        require_hash(&self.original)?;
        p.extend(self.original);
        field(p, &self.job, 1024)?;
        if let Some(root)=self.discovery_scope {require_hash(&root)?;p.push(0x52);p.extend(root);}
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let x = Self {
            drop: Intent::read(r)?,
            issued: r.u64()?,
            dropped: r.u64()?,
            at: InstantValue::read(r)?,
            root: hash(r)?,
            original: hash(r)?,
            job: text(r, 1024)?,
            discovery_scope:match r.u8(){Err(CodecError::Truncated)=>None,Ok(0x52)=>Some(hash(r)?),_=>return Err(CodecError::Kind)},
        };
        x.append(&mut Vec::new())?;
        Ok(x)
    }
}

/// Private lookup by a known signed DROP and one existing maintenance term. It cannot
/// discover jobs, choose a provider path, acquire the term, or authorize a mutation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lookup {
    pub tenant: String,
    pub principal: String,
    pub acl: u64,
    pub id: build::Id,
    pub table: Id,
    pub dropped: u64,
    pub original: [u8; 32],
    pub manifest: [u8; 32],
    pub epoch: i64,
    pub attempt: Id,
    pub rank: u16,
    pub owner: build::Owner,
}
impl Lookup {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = vec![1];
        field(&mut p, &self.tenant, 256)?;
        field(&mut p, &self.principal, 1024)?;
        if self.acl == 0
            || self.dropped == 0
            || self.epoch <= 0
            || self.attempt == [0; 16]
            || self.table == [0; 16]
            || self.owner.attempt != publication::uuid(&self.attempt)
            || self.rank >= 4096
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.acl.to_be_bytes());
        self.id.append(&mut p)?;
        p.extend(self.table);
        p.extend(self.dropped.to_be_bytes());
        for h in [&self.original, &self.manifest] {
            require_hash(h)?;
            p.extend(h);
        }
        p.extend(self.epoch.to_be_bytes());
        p.extend(self.attempt);
        p.extend(self.rank.to_be_bytes());
        self.owner.append(&mut p)?;
        Ok(p)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let t = Self {
            tenant: text(&mut r, 256)?,
            principal: text(&mut r, 1024)?,
            acl: r.u64()?,
            id: build::Id::read(&mut r)?,
            table: super::bytes(&mut r)?,
            dropped: r.u64()?,
            original: hash(&mut r)?,
            manifest: hash(&mut r)?,
            epoch: i64::from_be_bytes(super::bytes(&mut r)?),
            attempt: super::bytes(&mut r)?,
            rank: r.u16()?,
            owner: build::Owner::read(&mut r)?,
        };
        r.finish()?;
        if t.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(t)
    }
}

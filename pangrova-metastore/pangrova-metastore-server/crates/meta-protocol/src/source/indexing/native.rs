// SPDX-License-Identifier: Apache-2.0
//! Original signed Index DDL and its Native Generation job commit together.
//! This is a binding, not a second queue, an output or a READY declaration.
pub mod vector;
pub mod bm25;
pub mod committed;
use super::*;
use crate::source::generation::Submission;

pub fn is_index(s: &Submission) -> bool {
    matches!(s.artifact_type.as_str(), "VECTOR_INDEX" | "TEXT_INDEX")
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Launch {
    pub roster: [u8; 32],
    pub protected_until: InstantValue,
    pub submission: Submission,
}
impl Launch {
    fn check(&self, i: &Intent) -> Result<(), CodecError> {
        let d = i.definition.as_ref().ok_or(CodecError::Inconsistent)?;
        self.check_source(i,d,i.generation,&i.operation_id()?)
    }
    /// Validates an immutable job recipe. Caller proves either the actual Index DDL subject,
    /// or the original admitted Iceberg commit plus the retained creating DDL; they are not interchangeable.
    fn check_source(&self,i:&Intent,d:&Definition,generation:u32,attempt:&[u8])->Result<(),CodecError>{
        let s = &self.submission;
        let kind = match d.kind {
            11 => "VECTOR_INDEX",
            2 => "TEXT_INDEX",
            _ => return Err(CodecError::Kind),
        };
        let name = publication::uuid(&i.index_id);
        let tenant = publication::hex(&Sha256::digest(i.target.tenant.as_bytes()));
        let attempt = publication::hex(attempt);
        let job = format!(
            "index-build:tenant-{}:{name}:generation:{}:attempt:{attempt}",
            &tenant[..32],
            generation
        );
        let snapshot = publication::hex(&Sha256::digest(
            d.snapshot.snapshot_id.to_string().as_bytes(),
        ));
        if s.execution_kind != "BUILD"
            || s.artifact_type != kind
            || kind=="TEXT_INDEX" && bm25::Graph::parse(s).is_none()
            || s.tenant != i.target.tenant
            || s.principal != i.principal
            || s.artifact != name
            || s.generation != generation.to_string()
            || s.job != job
            || s.idempotency != format!("{job}:snapshot:{snapshot}")
            || s.pages.is_empty()
            || s.permissions.len() != 2
            || !["SELECT", "ALTER"].iter().all(|p| {
                s.permissions.iter().any(|a| {
                    a.privilege == *p
                        && a.catalog == i.target.catalog
                        && a.schema == i.target.schema
                        && a.table == i.target.table
                })
            })
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&self.roster)?;
        self.protected_until.validate()
    }
    pub(super) fn append(&self, i: &Intent, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.check(i)?;
        p.extend(self.roster);
        self.protected_until.append(p);
        self.submission.append(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            roster: hash(r)?,
            protected_until: InstantValue::read(r)?,
            submission: Submission::read(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    /// Original DDL header and definition, with the large job held solely in its Generation rows.
    pub declaration: Intent,
    pub root: [u8; 32],
    pub roster: [u8; 32],
    pub protected_until: InstantValue,
    pub job: String,
    pub digest: [u8; 32],
    pub statement: [u8; 32],
    /// When present, declaration and statement remain the *original signed DDL*, never a synthesized ALTER.
    pub committed: Option<Box<committed::Origin>>,
}
impl Binding {
    pub fn issued(i: &Intent, root: [u8; 32]) -> Result<Self, CodecError> {
        let l = i.native.as_ref().ok_or(CodecError::Inconsistent)?;
        l.check(i)?;
        let mut declaration = i.clone();
        declaration.native = None;
        Ok(Self {
            declaration,
            root,
            roster: l.roster,
            protected_until: l.protected_until,
            job: l.submission.job.clone(),
            digest: Sha256::digest(l.submission.canonical()?).into(),
            statement: i.statement_sha256()?,
            committed:None,
        })
    }
    pub fn key_for(
        g: u64,
        tenant: &str,
        artifact: &str,
        generation: &str,
    ) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([build::TAG, 5]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        field(&mut p, tenant, 256)?;
        let raw = u128::from_str_radix(&artifact.replace('-', ""), 16)
            .map_err(|_| CodecError::NonCanonical)?
            .to_be_bytes();
        let n = generation
            .parse::<u32>()
            .map_err(|_| CodecError::NonCanonical)?;
        if publication::uuid(&raw) != artifact || generation != n.to_string() {
            return Err(CodecError::NonCanonical);
        }
        build::Id {
            index: raw,
            generation: n,
        }
        .append(&mut p)?;
        Ok(p)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::key_for(
            g,
            &self.declaration.target.tenant,
            &publication::uuid(&self.declaration.index_id),
            &self.generation().to_string(),
        )
    }
    pub fn generation(&self)->u32{self.committed.as_ref().map_or(self.declaration.generation,|x|x.generation)}
    pub fn definition(&self)->Option<Definition>{
        let mut d=self.declaration.definition.clone()?;
        if let Some(c)=&self.committed{d.snapshot=c.snapshot.clone();}
        Some(d)
    }
    pub fn matches(&self, s: &Submission) -> Result<bool, CodecError> {
        if s.job != self.job
            || !is_index(s)
            || self.digest != <[u8; 32]>::from(Sha256::digest(s.canonical()?))
        {
            return Ok(false);
        }
        if let Some(c)=&self.committed{
            let Some(d)=self.definition() else{return Ok(false);};
            let attempt=c.attempt(&self.declaration,self.statement)?;
            return Ok(Launch{roster:self.roster,protected_until:self.protected_until,submission:s.clone()}
                    .check_source(&self.declaration,&d,c.generation,&attempt).is_ok());
        }
        let mut i = self.declaration.clone();
        i.native = Some(Box::new(Launch {
            roster: self.roster,
            protected_until: self.protected_until,
            submission: s.clone(),
        }));
        Ok(i.statement_sha256()? == self.statement)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.declaration.native.is_some()
            || !self
                .declaration
                .definition
                .as_ref()
                .is_some_and(|d| matches!(d.kind, 2 | 11))
        {
            return Err(CodecError::Inconsistent);
        }
        self.declaration.append(p)?;
        for h in [&self.root, &self.roster, &self.digest, &self.statement] {
            require_hash(h)?;
            p.extend(h);
        }
        self.protected_until.validate()?;
        self.protected_until.append(p);
        field(p, &self.job, 1024)?;
        if let Some(c)=&self.committed{c.attempt(&self.declaration,self.statement)?;p.push(0x63);c.append(p)?;}
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let out = Self {
            declaration: Intent::read(r)?,
            root: hash(r)?,
            roster: hash(r)?,
            digest: hash(r)?,
            statement: hash(r)?,
            protected_until: InstantValue::read(r)?,
            job: text(r, 1024)?,
            committed:match r.u8(){Err(CodecError::Truncated)=>None,Ok(0x63)=>Some(Box::new(committed::Origin::read(r)?)),
                Ok(_)=>return Err(CodecError::Kind),Err(e)=>return Err(e)},
        };
        out.append(&mut Vec::new())?;
        Ok(out)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultPointer {
    pub id: build::Id,
    pub job: String,
    pub original: [u8; 32],
    pub issued: u64,
    pub published: u64,
    pub manifest: [u8; 32],
    pub reports: [u8; 32],
    pub at: InstantValue,
}

// SPDX-License-Identifier: Apache-2.0
//! Commit-derived BM25 generations retain the original CREATE and exact published predecessor.
//! This is provenance, not a SQL Subject, lease, reader pin, admitted job or a second pointer.
use super::*;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Origin {
    pub generation: u32,
    pub predecessor: [u8; 32],
    pub predecessor_issued: u64,
    pub predecessor_published: u64,
    pub predecessor_manifest: [u8; 32],
    pub predecessor_reports: [u8; 32],
    pub journal_revision: u64,
    pub proposal: [u8; 32],
    pub commit_fingerprint: [u8; 32],
    pub writer: DdlExecutionOwner,
    pub snapshot: IcebergSnapshot,
}
impl Origin {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.generation == 0
            || self.generation > i32::MAX as u32
            || self.predecessor_issued == 0
            || self.predecessor_issued >= self.predecessor_published
            || self.predecessor_published >= self.journal_revision
            || self.snapshot.head_revision == 0
            || self.snapshot.snapshot_id == 0
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.generation.to_be_bytes());
        for h in [
            &self.predecessor,
            &self.predecessor_manifest,
            &self.predecessor_reports,
            &self.proposal,
            &self.commit_fingerprint,
        ] {
            require_hash(h)?;
            p.extend(h);
        }
        for n in [
            self.predecessor_issued,
            self.predecessor_published,
            self.journal_revision,
            self.snapshot.head_revision,
            self.snapshot.snapshot_id,
        ] {
            p.extend(n.to_be_bytes());
        }
        require_hash(&self.snapshot.head_sha256)?;
        p.extend(self.snapshot.head_sha256);
        self.writer.append(p)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            generation: r.u32()?,
            predecessor: hash(r)?,
            predecessor_manifest: hash(r)?,
            predecessor_reports: hash(r)?,
            proposal: hash(r)?,
            commit_fingerprint: hash(r)?,
            predecessor_issued: r.u64()?,
            predecessor_published: r.u64()?,
            journal_revision: r.u64()?,
            snapshot: IcebergSnapshot {
                head_revision: r.u64()?,
                snapshot_id: r.u64()?,
                head_sha256: hash(r)?,
            },
            writer: DdlExecutionOwner::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn attempt(&self, original: &Intent, statement: [u8; 32]) -> Result<[u8; 32], CodecError> {
        let d = original
            .definition
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        if d.kind != 2
            || original.generation != 0
            || original.native.is_some()
            || self.generation <= original.generation
            || d.snapshot.head_revision >= self.snapshot.head_revision
            || self.writer.execution_id == original.owner.execution_id
        {
            return Err(CodecError::Inconsistent);
        }
        require_hash(&statement)?;
        let mut p = b"PANGROVA-TEXT-INDEX-COMMITTED-FULL-CORPUS-V17\0".to_vec();
        p.extend(statement);
        p.extend(original.index_id);
        p.extend(original.target.table_uuid);
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}

/// Candidate request. Bytes submitted by the process alone cannot establish a committed
/// generation: Select/Apply derive Origin again from the journal, directory, current ACL and signed input.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    pub table: [u8; 16],
    pub proof: rebuild::Reconcile,
    pub attempt: [u8; 32],
    pub launch: Launch,
}
impl Request {
    pub(in crate::source) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table == [0; 16]
            || self.launch.submission.artifact_type != "TEXT_INDEX"
            || bm25::Graph::parse(&self.launch.submission).is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.table);
        self.proof.append(p)?;
        require_hash(&self.attempt)?;
        p.extend(self.attempt);
        require_hash(&self.launch.roster)?;
        p.extend(self.launch.roster);
        self.launch.protected_until.validate()?;
        self.launch.protected_until.append(p);
        self.launch.submission.append(p)
    }
    pub(in crate::source) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            table: bytes(r)?,
            proof: rebuild::Reconcile::read(r)?,
            attempt: hash(r)?,
            launch: Launch::read(r)?,
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
}
impl Binding {
    pub fn from_commit(
        predecessor: &Self,
        origin: Origin,
        launch: &Launch,
    ) -> Result<Self, CodecError> {
        let before = predecessor.definition().ok_or(CodecError::Inconsistent)?;
        if predecessor.declaration.generation != 0
            || before.kind != 2
            || predecessor.digest != origin.predecessor
            || predecessor.generation().checked_add(1) != Some(origin.generation)
            || origin.snapshot.head_revision <= before.snapshot.head_revision
            || origin.snapshot.snapshot_id == before.snapshot.snapshot_id
        {
            return Err(CodecError::Inconsistent);
        }
        let mut def = before;
        def.snapshot = origin.snapshot.clone();
        let attempt = origin.attempt(&predecessor.declaration, predecessor.statement)?;
        launch.check_source(&predecessor.declaration, &def, origin.generation, &attempt)?;
        Ok(Self {
            declaration: predecessor.declaration.clone(),
            root: predecessor.root,
            roster: launch.roster,
            protected_until: launch.protected_until,
            job: launch.submission.job.clone(),
            digest: Sha256::digest(launch.submission.canonical()?).into(),
            statement: predecessor.statement,
            committed: Some(Box::new(origin)),
        })
    }
}

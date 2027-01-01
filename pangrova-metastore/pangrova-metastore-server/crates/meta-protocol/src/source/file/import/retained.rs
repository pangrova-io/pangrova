// SPDX-License-Identifier: Apache-2.0
//! A reader pins one original Stage row. Caller-supplied checks never select a physical route.
use super::*;
use crate::source::publication::{DdlExecutionOwner, SourceIdentity};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub owner: DdlExecutionOwner,
    pub source: SourceIdentity,
    pub version: u64,
    pub fingerprint: Hash,
    pub manifest: Hash,
    pub manifest_bytes: u64,
    pub schema: Hash,
    pub field: String,
    pub publication: [u8; 16],
    pub expected: Option<Hash>,
}

impl Selection {
    pub fn decode(input: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(input);
        let Request::Retain(v) = Request::read(&mut r)? else {
            return Err(CodecError::Inconsistent);
        };
        r.finish()?;
        let mut p = vec![];
        v.append(&mut p)?;
        if p != input {
            return Err(CodecError::NonCanonical);
        }
        Ok(*v)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let o = &self.owner;
        o.append(&mut vec![])?;
        p.extend(o.coordinator_certificate_sha256);
        p.extend(o.coordinator_enrollment_revision.to_be_bytes());
        framed(p, o.owner_id.as_bytes())?;
        framed(p, o.owner_incarnation.as_bytes())?;
        p.extend(u64::MAX.to_be_bytes());
        p.extend(3u16.to_be_bytes());
        framed(p, o.execution_id.as_bytes())?;
        p.extend(o.fence.to_be_bytes());
        self.source.append(p)?;
        if self.version == 0
            || self.version > i64::MAX as u64
            || self.manifest_bytes == 0
            || self.manifest_bytes > 256 * 1024 * 1024
            || self.publication == [0; 16]
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.version.to_be_bytes());
        for h in [self.fingerprint, self.manifest, self.schema] {
            require_hash(&h)?;
            p.extend(h);
        }
        p.extend(self.manifest_bytes.to_be_bytes());
        valid_named_text(&self.field, 1024)?;
        framed(p, self.field.as_bytes())?;
        p.extend(self.publication);
        p.push(self.expected.is_some().into());
        if let Some(h) = self.expected {
            require_hash(&h)?;
            p.extend(h);
        }
        Ok(())
    }
    pub(super) fn read(
        r: &mut Cursor<'_>,
        certificate: Hash,
        enrollment: u64,
        owner_id: String,
        owner_incarnation: String,
    ) -> Result<Self, CodecError> {
        let owner = DdlExecutionOwner {
            owner_id,
            owner_incarnation,
            execution_id: text(r, 1024)?,
            fence: positive(r)? as i64,
            coordinator_certificate_sha256: certificate,
            coordinator_enrollment_revision: enrollment,
        };
        Ok(Self {
            owner,
            source: SourceIdentity::read(r)?,
            version: positive(r)?,
            fingerprint: hash(r)?,
            manifest: hash(r)?,
            schema: hash(r)?,
            manifest_bytes: positive(r)?,
            field: text(r, 1024)?,
            publication: id(r)?,
            expected: flag(r)?.then(|| hash(r)).transpose()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub selection: Selection,
    pub policy: u64,
    pub acceptance: Hash,
    pub job: [u8; 16],
    pub ordinal: u16,
    pub physical: Hash,
    pub read: Option<[u8; 16]>,
}
impl Pin {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.policy == 0 || self.policy > i64::MAX as u64 || self.selection.expected.is_none() {
            return Err(CodecError::Bounds);
        }
        exact::slot(1, self.job, self.ordinal)?;
        require_hash(&self.acceptance)?;
        require_hash(&self.physical)?;
        self.selection.append(p)?;
        p.extend(self.policy.to_be_bytes());
        p.extend(self.acceptance);
        p.extend(self.job);
        p.extend(self.ordinal.to_be_bytes());
        p.extend(self.physical);
        p.push(self.read.is_some().into());
        if let Some(event) = self.read {
            exact::audit(1, event)?;
            p.extend(event);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let Request::Retain(q) = Request::read(r)? else {
            return Err(CodecError::Inconsistent);
        };
        Ok(Self {
            selection: *q,
            policy: positive(r)?,
            acceptance: hash(r)?,
            job: id(r)?,
            ordinal: r.u16()?,
            physical: hash(r)?,
            read: flag(r)?.then(|| id(r)).transpose()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Root {
    pub locator: String,
    pub winner: exact::Winner,
    pub backend: Hash,
    pub bytes: u64,
    pub mime: String,
}
impl Root {
    pub fn digest(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-STAGE-FILE-MEMBER-V17\0".to_vec();
        p.extend(Sha256::digest(self.locator.as_bytes()));
        p.extend(self.winner.target.content);
        p.extend(self.bytes.to_be_bytes());
        framed(&mut p, self.mime.as_bytes())?;
        Ok(Sha256::digest(p).into())
    }
}

impl Selection {
    /// Resolve only within this version's bounded frozen row manifest. A physical winner
    /// can originate in another job, so its first reservation alone cannot prove membership.
    pub fn member(&self, job: &Job, frozen: &exact::Frozen) -> Option<u16> {
        let b = &frozen.binding;
        let o = &job.original;
        let accepted = job.progress.lifecycle.published.as_ref()?;
        if frozen.require_job(job).is_err()
            || !job.progress.lifecycle.started
            || job.progress.lifecycle.stopped
            || o.table != self.source.table
            || o.physical_table_id != self.source.table_id
            || self.source.table_uuid().ok()? != o.table_id
            || o.catalog_incarnation != self.source.deployment_incarnation
            || o.catalog_revision != self.source.deployment_revision
            || o.managed_column != self.field
            || job.stable_scope != self.source.stable_scope(&self.schema).ok()?
            || b.base.checked_add(1)? != self.version
            || accepted.fingerprint != self.fingerprint
            || accepted.snapshot != self.manifest
        {
            return None;
        }
        let id = id_text(&self.publication);
        let mut rows = frozen
            .locators
            .iter()
            .enumerate()
            .filter(|(_, s)| s.split('/').nth(4) == Some(id.as_str()));
        let (n, locator) = rows.next()?;
        let mime = mime(&o.paths[n].name);
        if rows.any(|(i, s)| s != locator || super::mime(&o.paths[i].name) != mime) {
            return None;
        }
        u16::try_from(n).ok()
    }

    pub fn resolve(
        &self,
        job: &Job,
        f: &exact::Frozen,
        ordinal: u16,
        winner: exact::Winner,
    ) -> Option<Root> {
        let n = usize::from(ordinal);
        if self.member(job, f)? != ordinal
            || !job.progress.joined(n)
            || self.publication != winner.target.id
        {
            return None;
        }
        f.require_locator(job, n, &winner).ok()?;
        let root = Root {
            backend: job.original.backend,
            locator: f.locators[n].clone(),
            bytes: job.progress.discovered.get(n)?.size,
            mime: mime(&job.original.paths[n].name).into(),
            winner,
        };
        if self.expected.is_some() && Some(root.digest().ok()?) != self.expected {
            return None;
        }
        Some(root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Same request as FileRegistryAuthorityClientTlsTest. A reply is scoped to all of these bytes.
    #[test]
    fn original_sql_and_member_are_part_of_the_stage_pin() {
        let mut member = b"PANGROVA-STAGE-FILE-MEMBER-V17\0".to_vec();
        member.extend([9; 32]);
        member.extend([10; 32]);
        member.extend(11u64.to_be_bytes());
        framed(&mut member, b"image/png").unwrap();
        let q = Selection {
            owner: DdlExecutionOwner {
                coordinator_certificate_sha256: [0x11; 32],
                coordinator_enrollment_revision: 3,
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                execution_id: "foreground".into(),
                fence: 7,
            },
            source: SourceIdentity {
                table: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "sales".into(),
                    table: "orders".into(),
                },
                table_id: "physical".into(),
                dataset_uri: "s3://bucket/t".into(),
                generation: 1,
                deployment_incarnation: "catalog".into(),
                deployment_revision: 2,
                exact_storage_scope_sha256: [3; 32],
            },
            version: 4,
            fingerprint: [5; 32],
            manifest: [6; 32],
            schema: [7; 32],
            manifest_bytes: 8,
            field: "media".into(),
            publication: 0x11111111222233334444555555555555u128.to_be_bytes(),
            expected: Some(Sha256::digest(&member).into()),
        };
        let command = Request::Retain(Box::new(q.clone()));
        let mut p = vec![];
        command.append(&mut p).unwrap();
        assert_eq!(Selection::decode(&p).unwrap(), q);
        assert_eq!(
            encode_lower(&command.digest().unwrap()),
            "4752fd675300faaaddb178df47d185ae92ed75ef2eb318434d6311d774e0ed19"
        );
        p.push(0);
        assert!(Selection::decode(&p).is_err());
        let mut replaced = q.clone();
        replaced.owner.fence += 1;
        assert_ne!(
            command.digest().unwrap(),
            Request::Retain(Box::new(replaced)).digest().unwrap()
        );
        let pin = exact::Cell::Pin(Box::new(Pin {
            selection: q,
            policy: 8,
            acceptance: [12; 32],
            job: [14; 16],
            ordinal: 0,
            physical: [15; 32],
            read: None,
        }));
        let mut bytes = vec![];
        pin.append(&mut bytes).unwrap();
        let mut r = Cursor::new(&bytes);
        assert_eq!(exact::Cell::read(&mut r).unwrap(), pin);
        r.finish().unwrap();
        assert_eq!(pin.key(3).unwrap(), exact::pin(3, "foreground").unwrap());
        assert_ne!(pin.key(3).unwrap(), exact::pin(3, "unrelated").unwrap());
    }
}

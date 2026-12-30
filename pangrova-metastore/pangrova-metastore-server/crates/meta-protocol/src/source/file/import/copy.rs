// SPDX-License-Identifier: Apache-2.0
//! Exact COPY source capability. Only nonce digests cross the Raft boundary.
//! The primary key fences a second root and a task cannot switch its parent.
use super::*;
use crate::source::publication::DdlExecutionOwner;

pub const COPY_TAG: u8 = 108;
const MAX_GRANTS: usize = 256;
const MAX_TEXT: usize = 1024;
const MAX_URI: usize = 4096;

fn put(p: &mut Vec<u8>, s: &str, limit: usize) -> Result<(), CodecError> {
    valid_named_text(s, limit)?;
    if s.len() > limit {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn ensure(condition: bool) -> Result<(), CodecError> {
    condition.then_some(()).ok_or(CodecError::Inconsistent)
}
pub fn copy_key(g: u64, execution: &str, attempt: &str) -> Result<Vec<u8>, CodecError> {
    let mut p = generation_prefix(g)?;
    p.extend([COPY_TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    put(&mut p, execution, MAX_TEXT)?;
    put(&mut p, attempt, MAX_TEXT)?;
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyOwner {
    pub owner: DdlExecutionOwner,
    pub tenant: String,
    pub principal: String,
    pub attempt: String,
    pub epoch: u64,
    pub deadline: u64,
}
impl CopyOwner {
    pub fn decode_recovery(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let owner = Self::read(&mut r)?;
        r.finish()?;
        let mut encoded = vec![];
        owner.append(&mut encoded)?;
        ensure(bytes == encoded)?;
        Ok(owner)
    }

    pub fn recovery_digest(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-COPY-RECOVERY-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    pub fn expires(&self) -> InstantValue {
        InstantValue {
            epoch_second: (self.deadline / 1000) as i64,
            nano: (self.deadline % 1000) as u32 * 1_000_000,
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        copy_key(g, &self.owner.execution_id, &self.attempt)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        for s in [&self.tenant, &self.principal, &self.attempt] {
            put(p, s, MAX_TEXT)?;
        }
        for n in [self.epoch, self.deadline] {
            ensure(n > 0 && n <= i64::MAX as u64)?;
            p.extend(n.to_be_bytes());
        }
        self.expires().validate()
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            tenant: text(r, MAX_TEXT)?,
            principal: text(r, MAX_TEXT)?,
            attempt: text(r, MAX_TEXT)?,
            epoch: positive(r)?,
            deadline: positive(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyTarget {
    pub name: String,
    pub incarnation: [u8; 16],
    pub revision: u64,
    pub url: String,
    pub root: String,
    pub backend: Hash,
}
impl CopyTarget {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        put(p, &self.name, MAX_TEXT)?;
        ensure(
            self.incarnation != [0; 16] && self.revision > 0 && self.revision <= i64::MAX as u64,
        )?;
        p.extend(self.incarnation);
        p.extend(self.revision.to_be_bytes());
        for uri in [&self.url, &self.root] {
            let components = uri.strip_prefix("s3://").ok_or(CodecError::Inconsistent)?;
            ensure(
                !components
                    .split('/')
                    .any(|part| matches!(part, "" | "." | ".."))
                    && !uri.contains(['?', '#', '%', '\\'])
                    && !components
                        .split('/')
                        .next()
                        .is_some_and(|name| name.contains(['@', ':'])),
            )?;
            put(p, uri, MAX_URI)?;
        }
        require_hash(&self.backend)?;
        p.extend(self.backend);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            name: text(r, MAX_TEXT)?,
            incarnation: id(r)?,
            revision: positive(r)?,
            url: text(r, MAX_URI)?,
            root: text(r, MAX_URI)?,
            backend: hash(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyProof {
    pub version: String,
    pub content: Hash,
    pub size: u64,
}
impl CopyProof {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        ensure(self.version != "null" && self.size <= i64::MAX as u64)?;
        put(p, &self.version, MAX_TEXT)?;
        require_hash(&self.content)?;
        p.extend(self.content);
        p.extend(self.size.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            version: text(r, MAX_TEXT)?,
            content: hash(r)?,
            size: r.u64()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CopyAction {
    Issue(CopyTarget),
    Frozen(String),
    Redeem(CopyTarget),
    Record(CopyTarget, CopyProof),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyRequest {
    pub actor: CopyOwner,
    pub nonce: Hash,
    pub action: CopyAction,
}
impl CopyRequest {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let o = &self.actor.owner;
        p.extend(o.coordinator_certificate_sha256);
        p.extend(o.coordinator_enrollment_revision.to_be_bytes());
        put(p, &o.owner_id, MAX_TEXT)?;
        put(p, &o.owner_incarnation, MAX_TEXT)?;
        p.extend(u64::MAX.to_be_bytes());
        p.extend(1u16.to_be_bytes());
        self.actor.append(p)?;
        require_hash(&self.nonce)?;
        p.extend(self.nonce);
        match &self.action {
            CopyAction::Issue(t) => {
                p.push(1);
                t.append(p)?;
            }
            CopyAction::Frozen(parent) => {
                p.push(2);
                ensure(parent != &self.actor.attempt)?;
                put(p, parent, MAX_TEXT)?;
            }
            CopyAction::Redeem(t) => {
                p.push(3);
                t.append(p)?;
            }
            CopyAction::Record(t, proof) => {
                p.push(4);
                t.append(p)?;
                proof.append(p)?;
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            actor: CopyOwner::read(r)?,
            nonce: hash(r)?,
            action: match r.u8()? {
                1 => CopyAction::Issue(CopyTarget::read(r)?),
                2 => CopyAction::Frozen(text(r, MAX_TEXT)?),
                3 => CopyAction::Redeem(CopyTarget::read(r)?),
                4 => CopyAction::Record(CopyTarget::read(r)?, CopyProof::read(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut r = Cursor::new(bytes);
        let Request::Copy(c) = Request::read(&mut r)? else {
            return Err(CodecError::Kind);
        };
        r.finish()?;
        let mut p = vec![];
        c.append(&mut p)?;
        ensure(bytes == p)?;
        Ok(*c)
    }
}

/// A derived grant inherits the exact managed content. Its bearer cannot read
/// a new source version or create a new root by submitting another proof.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyRow {
    pub actor: CopyOwner,
    pub acl: u64,
    pub target: CopyTarget,
    pub parent: Option<String>,
    pub proof: Option<CopyProof>,
    pub tickets: Vec<(Hash, bool)>,
}
impl CopyRow {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.actor.key(g)
    }
    pub fn inherits(&self, r: &Self) -> bool {
        r.parent.is_none()
            && self.parent.as_ref() == Some(&r.actor.attempt)
            && self.actor.owner.execution_id == r.actor.owner.execution_id
            && self.actor.principal == r.actor.principal
            && self.actor.tenant == r.actor.tenant
            && self.acl == r.acl
            && self.target == r.target
            && self.proof.is_some()
            && self.proof == r.proof
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.actor.append(p)?;
        ensure(self.acl > 0 && self.acl <= i64::MAX as u64)?;
        p.extend(self.acl.to_be_bytes());
        self.target.append(p)?;
        p.push(self.parent.is_some().into());
        if let Some(parent) = &self.parent {
            ensure(parent != &self.actor.attempt && self.proof.is_some())?;
            put(p, parent, MAX_TEXT)?;
        } else {
            ensure(self.tickets.len() == 1 && (self.proof.is_none() || self.tickets[0].1))?;
        }
        p.push(self.proof.is_some().into());
        if let Some(proof) = &self.proof {
            proof.append(p)?;
        }
        ensure((1..=MAX_GRANTS).contains(&self.tickets.len()))?;
        p.extend((self.tickets.len() as u16).to_be_bytes());
        let mut unique = std::collections::BTreeSet::new();
        for (ticket, redeemed) in &self.tickets {
            require_hash(ticket)?;
            ensure(unique.insert(ticket))?;
            p.extend(ticket);
            p.push((*redeemed).into());
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let actor = CopyOwner::read(r)?;
        let acl = positive(r)?;
        let target = CopyTarget::read(r)?;
        let parent = flag(r)?.then(|| text(r, MAX_TEXT)).transpose()?;
        let proof = flag(r)?.then(|| CopyProof::read(r)).transpose()?;
        let n = r.u16()? as usize;
        ensure((1..=MAX_GRANTS).contains(&n))?;
        let mut tickets = vec![];
        for _ in 0..n {
            tickets.push((hash(r)?, flag(r)?));
        }
        let row = Self {
            actor,
            acl,
            target,
            parent,
            proof,
            tickets,
        };
        row.append(&mut vec![])?;
        Ok(row)
    }
    pub fn apply(
        old: Option<Self>,
        req: &CopyRequest,
        acl: u64,
        parent: Option<Self>,
    ) -> Result<Self, CodecError> {
        let grant = (req.nonce, false);
        if let Some(mut r) = old {
            ensure(r.actor == req.actor && r.acl == acl)?;
            match &req.action {
                CopyAction::Issue(t) => ensure(
                    r.target == *t
                        && r.parent.is_none()
                        && r.tickets.first().is_some_and(|t| t.0 == req.nonce),
                )?,
                CopyAction::Frozen(id) => {
                    ensure(
                        r.parent.as_ref() == Some(id)
                            && parent.as_ref().is_some_and(|p| r.inherits(p)),
                    )?;
                    if !r.tickets.iter().any(|(n, _)| n == &req.nonce) {
                        ensure(r.tickets.len() < MAX_GRANTS)?;
                        r.tickets.push(grant);
                    }
                }
                CopyAction::Redeem(t) => {
                    ensure(*t == r.target)?;
                    let entry = r
                        .tickets
                        .iter_mut()
                        .find(|(n, _)| n == &req.nonce)
                        .ok_or(CodecError::Inconsistent)?;
                    entry.1 = true;
                }
                CopyAction::Record(t, proof) => {
                    ensure(
                        *t == r.target
                            && r.tickets.contains(&(req.nonce, true))
                            && r.proof.as_ref().is_none_or(|p| p == proof),
                    )?;
                    r.proof = Some(proof.clone());
                }
            }
            return Ok(r);
        }
        let actor = req.actor.clone();
        let tickets = vec![grant];
        match &req.action {
            CopyAction::Issue(t) => Ok(Self {
                actor,
                acl,
                tickets,
                target: t.clone(),
                parent: None,
                proof: None,
            }),
            CopyAction::Frozen(id) => {
                let root = parent.ok_or(CodecError::Inconsistent)?;
                let row = Self {
                    actor,
                    acl,
                    tickets,
                    target: root.target.clone(),
                    parent: Some(id.clone()),
                    proof: root.proof.clone(),
                };
                ensure(row.inherits(&root))?;
                Ok(row)
            }
            _ => Err(CodecError::Inconsistent),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::publication::SourceCell;

    fn actor() -> CopyOwner {
        CopyOwner {
            owner: DdlExecutionOwner {
                execution_id: "query-a".into(),
                owner_id: "coordinator-one".into(),
                owner_incarnation: "inc-one".into(),
                fence: 4,
                coordinator_certificate_sha256: [1; 32],
                coordinator_enrollment_revision: 3,
            },
            tenant: "tenant-a".into(),
            principal: "alice".into(),
            attempt: "original".into(),
            epoch: 7,
            deadline: 20_000,
        }
    }

    fn target() -> CopyTarget {
        CopyTarget {
            name: "incoming".into(),
            incarnation: [2; 16],
            revision: 9,
            url: "s3://bucket/data/file".into(),
            root: "s3://managed/root".into(),
            backend: [3; 32],
        }
    }

    fn grant(action: CopyAction) -> CopyRequest {
        CopyRequest {
            actor: actor(),
            nonce: [4; 32],
            action,
        }
    }

    fn proof() -> CopyProof {
        CopyProof {
            version: "first-version".into(),
            content: [5; 32],
            size: 8192,
        }
    }

    fn reload(row: &CopyRow) -> CopyRow {
        let bytes = SourceCell::CopySource(Box::new(row.clone()))
            .encode(11)
            .unwrap();
        let (11, SourceCell::CopySource(loaded)) = SourceCell::decode(&bytes).unwrap() else {
            panic!()
        };
        assert_eq!(&*loaded, row);
        *loaded
    }

    #[test]
    fn exact_ticket_round_trip_and_original_scope_are_mandatory() {
        let issue = grant(CopyAction::Issue(target()));
        let mut bytes = vec![];
        issue.append(&mut bytes).unwrap();
        assert_eq!(CopyRequest::decode(&bytes).unwrap(), issue);
        bytes[0] ^= 1;
        assert!(CopyRequest::decode(&bytes).is_err());
        bytes[0] ^= 1;
        bytes.push(0);
        assert!(CopyRequest::decode(&bytes).is_err());
        let old = reload(&CopyRow::apply(None, &issue, 1, None).unwrap());
        let retry =
            |q: &CopyRequest, revision| CopyRow::apply(Some(old.clone()), q, revision, None);
        let second = CopyRequest {
            nonce: [9; 32],
            ..issue.clone()
        };
        assert!(retry(&second, 1).is_err());
        assert_eq!(retry(&issue, 1).unwrap(), old);
        let read = grant(CopyAction::Redeem(target()));
        let mut tampered = read.clone();
        tampered.nonce[0] ^= 1;
        assert!(retry(&tampered, 1).is_err());
        for mutate in [
            (|o: &mut CopyOwner| o.tenant.push('x')) as fn(&mut CopyOwner),
            |o| o.principal.push('x'),
            |o| o.attempt.push('x'),
            |o| o.epoch += 1,
            |o| o.deadline += 1,
            |o| o.owner.execution_id.push('x'),
            |o| o.owner.owner_id.push('x'),
            |o| o.owner.owner_incarnation.push('x'),
            |o| o.owner.fence += 1,
            |o| o.owner.coordinator_certificate_sha256[0] ^= 1,
            |o| o.owner.coordinator_enrollment_revision += 1,
        ] {
            let mut changed = read.clone();
            mutate(&mut changed.actor);
            assert!(retry(&changed, 1).is_err());
        }
        for mutate in [
            (|t: &mut CopyTarget| t.name.push('x')) as fn(&mut CopyTarget),
            |t| t.incarnation[0] ^= 1,
            |t| t.revision += 1,
            |t| t.url.push('x'),
            |t| t.root.push('x'),
            |t| t.backend[0] ^= 1,
        ] {
            let mut changed = target();
            mutate(&mut changed);
            assert!(retry(&grant(CopyAction::Redeem(changed)), 1).is_err());
        }
        let record = grant(CopyAction::Record(target(), proof()));
        assert!(retry(&record, 1).is_err());
        let redeemed = reload(&retry(&read, 1).unwrap());
        let confirmed = reload(&CopyRow::apply(Some(redeemed), &record, 1, None).unwrap());
        assert_eq!(
            CopyRow::apply(Some(confirmed.clone()), &record, 1, None).unwrap(),
            confirmed
        );
        let mut changed = proof();
        changed.version.push('x');
        assert!(CopyRow::apply(
            Some(confirmed.clone()),
            &grant(CopyAction::Record(target(), changed)),
            1,
            None
        )
        .is_err());
        for revision in [2, 3] {
            assert!(CopyRow::apply(Some(confirmed.clone()), &read, revision, None).is_err());
        }
    }

    #[test]
    fn derived_delivery_inherits_one_sealed_proof_and_stays_bounded() {
        let first = grant(CopyAction::Issue(target()));
        let mut root = CopyRow::apply(None, &first, 1, None).unwrap();
        let mut child = grant(CopyAction::Frozen(root.actor.attempt.clone()));
        child.actor.attempt = "derived".into();
        child.nonce = [7; 32];
        assert!(CopyRow::apply(None, &child, 1, Some(root.clone())).is_err());
        root = CopyRow::apply(Some(root), &grant(CopyAction::Redeem(target())), 1, None).unwrap();
        root = reload(
            &CopyRow::apply(
                Some(root),
                &grant(CopyAction::Record(target(), proof())),
                1,
                None,
            )
            .unwrap(),
        );
        assert!(CopyRow::apply(None, &child, 2, Some(root.clone())).is_err());
        let mut row = reload(&CopyRow::apply(None, &child, 1, Some(root.clone())).unwrap());
        assert!(row.inherits(&root));
        assert_ne!(root.key(1).unwrap(), row.key(1).unwrap());
        assert_ne!(row.key(1).unwrap(), row.key(2).unwrap());
        let mut foreign = root.clone();
        foreign.target.incarnation[0] ^= 1;
        assert!(!row.inherits(&foreign));
        assert!(CopyRow::apply(Some(row.clone()), &child, 1, Some(foreign)).is_err());
        for i in 1..MAX_GRANTS {
            child.nonce[..2].copy_from_slice(&(i as u16).to_be_bytes());
            row = CopyRow::apply(Some(row), &child, 1, Some(root.clone())).unwrap();
        }
        let full = reload(&row);
        assert_eq!(full.tickets.len(), MAX_GRANTS);
        assert_eq!(
            CopyRow::apply(Some(row.clone()), &child, 1, Some(root.clone())).unwrap(),
            full
        );
        child.nonce = [9; 32];
        assert!(CopyRow::apply(Some(row), &child, 1, Some(root)).is_err());
    }
}

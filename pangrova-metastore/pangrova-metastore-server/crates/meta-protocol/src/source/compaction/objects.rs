// SPDX-License-Identifier: Apache-2.0
//! Typed compaction admission and version-specific object acknowledgements. Metadata
//! belongs to the original run, stage output to one issued group and attempt.
use super::*;
use crate::{
    command::read_frame,
    managed::iceberg::{IcebergInputRequest, IcebergReadPurpose, IcebergSnapshot},
};

impl PageId {
    pub fn objects_key(&self, g: u64, group: Option<u64>) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        p.push(5);
        self.append(&mut p)?;
        if let Some(n) = group {
            self.require_group(n)?;
            p.push(1);
            p.extend(n.to_be_bytes());
        } else if self.ordinal != 0 {
            return Err(CodecError::Bounds);
        } else {
            p.push(0);
        }
        Ok(p)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Group {
    pub number: u64,
    pub attempt: Id,
    pub request: Hash,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Slot {
    pub kind: u8,
    pub id: Id,
    pub uri: String,
    pub bytes: u64,
    pub digest: Hash,
    pub state: u8,
    pub version: Option<String>,
}
/// The original Iceberg tags remain 0/1. Paimon uses 2/3 and persists an
/// explicit begin/seal because its SDK discovers output keys incrementally.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Iceberg,
    Admitted,
    Writing,
    Sealed(Hash),
    LanceAdmitted,
    LanceWriting,
    LanceSealed(Hash),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Input {
    pub tenant: String,
    pub principal: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub schema: String,
    pub table: String,
    pub authorization_revision: u64,
    pub catalog_revision: u64,
    pub head_revision: u64,
    pub snapshot_id: u64,
    pub head_sha256: Hash,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ledger {
    pub id: PageId,
    pub group: Option<Group>,
    pub input: Input,
    pub phase: Phase,
    pub fingerprint: Hash,
    pub scope: Hash,
    pub root: String,
    pub slots: Vec<Slot>,
}
fn text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 8192)?).map_err(|_| CodecError::Utf8)
}
fn write(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.trim().is_empty() || s.len() > 8192 || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
impl Phase {
    pub fn lance(self)->bool {
        matches!(self,Self::LanceAdmitted|Self::LanceWriting|Self::LanceSealed(_))
    }
}
impl Ledger {
    pub fn iceberg(&self) -> Result<IcebergInputRequest, CodecError> {
        if self.phase != Phase::Iceberg {
            return Err(CodecError::Kind);
        }
        let q = &self.input;
        let request = IcebergInputRequest {
            tenant: q.tenant.clone(),
            principal: q.principal.clone(),
            catalog: q.catalog.clone(),
            catalog_incarnation: q.catalog_incarnation.clone(),
            schema: q.schema.clone(),
            table: q.table.clone(),
            authorization_revision: q.authorization_revision,
            catalog_revision: q.catalog_revision,
            table_uuid: Some(self.id.table),
            snapshot: Some(IcebergSnapshot {
                head_revision: q.head_revision,
                snapshot_id: q.snapshot_id,
                head_sha256: q.head_sha256,
            }),
            purpose: IcebergReadPurpose::Select,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.id
            .objects_key(g, self.group.as_ref().map(|g| g.number))
    }
    pub fn admission(&self) -> PageId {
        PageId {
            ordinal: 0,
            ..self.id.clone()
        }
    }
    pub fn same_parent(&self, other: &Self) -> bool {
        self.admission() == other.admission()
            && (self.phase == Phase::Iceberg) == (other.phase == Phase::Iceberg)
            && self.phase.lance() == other.phase.lance()
            && self.fingerprint == other.fingerprint
            && self.scope == other.scope
            && self.root == other.root
            && self.input == other.input
    }
    /// A lost start reply must never authorize a second submission. Read-only
    /// validation has a different action bit from a state transition.
    pub fn advances(&self, before: Option<&Self>) -> bool {
        let Some(old) = before else {
            if self.phase.lance(){
                return match (&self.group,self.phase) {
                    (None,Phase::LanceAdmitted)=>self.slots.is_empty(),
                    (Some(_),Phase::LanceWriting)=>!self.slots.is_empty()&&self.slots.iter().all(|s|s.state==0),
                    _=>false,
                };
            }
            if self.phase != Phase::Iceberg {
                return self.slots.is_empty()
                    && matches!(
                        (&self.group, self.phase),
                        (None, Phase::Admitted) | (Some(_), Phase::Writing)
                    );
            }
            return if self.group.is_none() {
                self.slots.is_empty()
            } else {
                !self.slots.is_empty() && self.slots.iter().all(|s| s.state == 0)
            };
        };
        if !self.same_parent(old) || self.group != old.group || self.id != old.id {
            return false;
        }
        if old.phase != self.phase {
            if self.phase.lance(){
                return match (old.phase,self.phase){
                    (Phase::LanceAdmitted,Phase::LanceWriting)=>self.group.is_none() && self.slots.iter().all(|s|s.state==0),
                    (Phase::LanceWriting,Phase::LanceSealed(proof))=>self.slots==old.slots &&
                        old.seal_digest().ok()==Some(proof),
                    _=>false,
                };
            }
            return self.slots == old.slots
                && (!matches!(self.phase, Phase::Sealed(_)) || self.slots.iter().all(|s| s.state == 3))
                && matches!(
                    (old.phase, self.phase),
                    (Phase::Admitted, Phase::Writing) | (Phase::Writing, Phase::Sealed(_))
                );
        }
        if !matches!(self.phase, Phase::Iceberg | Phase::Writing | Phase::LanceWriting) {
            return false;
        }
        if self.slots.len() != old.slots.len() {
            return (self.group.is_none() || self.phase == Phase::Writing)
                && self.slots.len() == old.slots.len() + 1
                && self.slots.starts_with(&old.slots)
                && self.slots.last().is_some_and(|s| s.state == 0);
        }
        let mut changes = self.slots.iter().zip(&old.slots).filter(|(a, b)| a != b);
        let Some((a, b)) = changes.next() else {
            return false;
        };
        changes.next().is_none()
            && a.kind == b.kind
            && a.id == b.id
            && a.uri == b.uri
            && a.bytes == b.bytes
            && a.digest == b.digest
            && a.state == b.state + 1
            && (b.version.is_none() || a.version == b.version)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let start = p.len();
        crate::managed::format::canonical_root(&self.root)?;
        self.key(1)?;
        self.id.append(p)?;
        let format = if self.phase == Phase::Iceberg { 0 } else if self.phase.lance(){4}else{2};
        if self.phase.lance(){ self.check_lance_slots()?; }
        if let Some(g) = &self.group {
            if g.attempt == [0; 16] || self.slots.is_empty() && format == 0 {
                return Err(CodecError::Bounds);
            }
            require_hash(&g.request)?;
            p.push(format + 1);
            p.extend(g.number.to_be_bytes());
            p.extend(g.attempt);
            p.extend(g.request);
        } else {
            p.push(format)
        }
        let v = &self.input;
        match self.phase {
            Phase::Iceberg => {
                self.iceberg()?;
            }
            Phase::Admitted | Phase::LanceAdmitted if self.slots.is_empty() => p.push(0),
            Phase::Writing | Phase::LanceWriting => p.push(1),
            Phase::Sealed(proof)|Phase::LanceSealed(proof) if self.slots.iter().all(|s| s.state == 3) => {
                require_hash(&proof)?;
                p.push(2);
                p.extend(proof);
            }
            _ => return Err(CodecError::Inconsistent),
        }
        for s in [
            &v.tenant,
            &v.principal,
            &v.catalog,
            &v.catalog_incarnation,
            &v.schema,
            &v.table,
            &self.root,
        ] {
            write(p, s)?
        }
        for n in [
            v.authorization_revision,
            v.catalog_revision,
            v.head_revision,
            v.snapshot_id,
        ] {
            if n == 0 || n > i64::MAX as u64 {
                return Err(CodecError::Bounds);
            }
            p.extend(n.to_be_bytes())
        }
        for h in [&v.head_sha256, &self.fingerprint, &self.scope] {
            require_hash(h)?;
            p.extend(h)
        }
        if self.slots.len() > 60 {
            return Err(CodecError::Bounds);
        }
        p.push(self.slots.len() as u8);
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        let prefix = format!("{}/", self.root);
        let mut reserve = if matches!(self.phase,Phase::Writing|Phase::LanceWriting) {
            32usize
        } else {
            0
        };
        for slot in &self.slots {
            if !ids.insert(slot.id)
                || !names.insert(&slot.uri)
                || slot.kind > 4
                || slot.kind != 0 && (format == 0 || format==2 && self.group.is_none())
                || slot.id == [0; 16]
                || !slot.uri.starts_with(&prefix)
                || slot.bytes > i64::MAX as u64
                || slot.state > 3
                || (slot.state >= 2) != slot.version.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            require_hash(&slot.digest)?;
            crate::managed::format::canonical_root(&slot.uri)?;
            if format > 0 {
                p.push(slot.kind);
            }
            p.extend(slot.id);
            write(p, &slot.uri)?;
            p.extend(slot.bytes.to_be_bytes());
            p.extend(slot.digest);
            p.push(slot.state);
            if let Some(version) = &slot.version {
                if version.len() > 1024 || version == "null" || version.contains(' ') {
                    return Err(CodecError::Bounds);
                }
                write(p, version)?;
            } else {
                reserve += 1026
            }
        }
        // Budget for every future version *before* issuing any provider write.
        if p.len() - start + reserve > 60 * 1024 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let page = PageId::read(r)?;
        let format = r.u8()?;
        let group = match format {
            0 | 2 | 4 => None,
            1 | 3 | 5 => Some(Group {
                number: r.u64()?,
                attempt: id(r)?,
                request: hash(r)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        let phase = if format < 2 {
            Phase::Iceberg
        } else if format>=4 {
            match r.u8()? {
                0=>Phase::LanceAdmitted,
                1=>Phase::LanceWriting,
                2=>Phase::LanceSealed(hash(r)?),
                _=>return Err(CodecError::Kind),
            }
        } else {
            match r.u8()? {
                0 => Phase::Admitted,
                1 => Phase::Writing,
                2 => Phase::Sealed(hash(r)?),
                _ => return Err(CodecError::Kind),
            }
        };
        let tenant = text(r)?;
        let principal = text(r)?;
        let catalog = text(r)?;
        let catalog_incarnation = text(r)?;
        let schema = text(r)?;
        let table = text(r)?;
        let root = text(r)?;
        let input = Input {
            tenant,
            principal,
            catalog,
            catalog_incarnation,
            schema,
            table,
            authorization_revision: r.u64()?,
            catalog_revision: r.u64()?,
            head_revision: r.u64()?,
            snapshot_id: r.u64()?,
            head_sha256: hash(r)?,
        };
        let fingerprint = hash(r)?;
        let scope = hash(r)?;
        let mut slots = Vec::new();
        for _ in 0..r.u8()? {
            let kind = if format > 1 { r.u8()? } else { 0 };
            let id = id(r)?;
            let uri = text(r)?;
            let bytes = r.u64()?;
            let digest = hash(r)?;
            let state = r.u8()?;
            let version = if state >= 2 { Some(text(r)?) } else { None };
            slots.push(Slot {
                kind,
                id,
                uri,
                bytes,
                digest,
                state,
                version,
            });
        }
        let ledger = Self {
            id: page,
            group,
            input,
            phase,
            fingerprint,
            scope,
            root,
            slots,
        };
        ledger.append(&mut Vec::new())?;
        Ok(ledger)
    }
}

/// The fresh table term of a successor is distinct from the original run's term.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Claim {
    pub epoch: i64,
    pub attempt: Id,
}
impl Claim {
    pub(super) fn append(
        p: &mut Vec<u8>,
        value: Option<Self>,
        page: &PageId,
    ) -> Result<(), CodecError> {
        if let Some(v) = value {
            if v.epoch <= page.epoch || v.attempt == [0; 16] || v.attempt == page.run {
                return Err(CodecError::Inconsistent);
            }
            p.push(1);
            p.extend(v.epoch.to_be_bytes());
            p.extend(v.attempt)
        } else {
            p.push(0)
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Option<Self>, CodecError> {
        match r.u8()? {
            0 => Ok(None),
            1 => Ok(Some(Self {
                epoch: r.u64()? as i64,
                attempt: id(r)?,
            })),
            _ => Err(CodecError::Kind),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Candidate {
    pub metadata: String,
    pub parent: Hash,
    pub snapshot: u64,
    pub sequence: u64,
    pub membership: Hash,
    pub after: String,
    pub settlement: Hash,
    pub manifest_list: String,
    pub selected: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Publication {
    pub page: PageId,
    pub claim: Option<Claim>,
    pub fingerprint: Hash,
    pub candidate: Option<Candidate>,
}
impl Publication {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.page.ordinal != 0 {
            return Err(CodecError::Bounds);
        }
        self.page.append(p)?;
        Claim::append(p, self.claim, &self.page)?;
        require_hash(&self.fingerprint)?;
        p.extend(self.fingerprint);
        if let Some(v) = &self.candidate {
            if v.snapshot == 0
                || v.sequence == 0
                || v.snapshot > i64::MAX as u64
                || v.sequence > i64::MAX as u64
            {
                return Err(CodecError::Bounds);
            }
            for hash in [&v.parent, &v.membership, &v.settlement] {
                require_hash(hash)?
            }
            p.push(1);
            write(p, &v.metadata)?;
            p.extend(v.parent);
            p.extend(v.snapshot.to_be_bytes());
            p.extend(v.sequence.to_be_bytes());
            p.extend(v.membership);
            write(p, &v.after)?;
            p.extend(v.settlement);
            if !(1..=1025).contains(&v.selected.len())
                || v.selected.windows(2).any(|a| a[0] >= a[1])
                || v.metadata == v.manifest_list
                || v.selected.binary_search(&v.manifest_list).is_err()
                || v.selected.binary_search(&v.metadata).is_err()
            {
                return Err(CodecError::Inconsistent);
            }
            write(p, &v.manifest_list)?;
            p.extend((v.selected.len() as u16).to_be_bytes());
            for uri in &v.selected {
                write(p, uri)?
            }
        } else {
            p.push(0)
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            page: PageId::read(r)?,
            claim: Claim::read(r)?,
            fingerprint: hash(r)?,
            candidate: match r.u8()? {
                0 => None,
                1 => Some(Candidate {
                    metadata: text(r)?,
                    parent: hash(r)?,
                    snapshot: r.u64()?,
                    sequence: r.u64()?,
                    membership: hash(r)?,
                    after: text(r)?,
                    settlement: hash(r)?,
                    manifest_list: text(r)?,
                    selected: {
                        let n = r.u16()?;
                        if n > 1025 {
                            return Err(CodecError::Bounds);
                        }
                        (0..n).map(|_| text(r)).collect::<Result<_, _>>()?
                    },
                }),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger() -> Ledger {
        Ledger {
            id: PageId {
                table: [1; 16],
                run: [2; 16],
                epoch: 3,
                ordinal: 0,
            },
            group: Some(Group {
                number: 1,
                attempt: [6; 16],
                request: [7; 32],
            }),
            phase: Phase::Iceberg,
            input: Input {
                tenant: "one".into(),
                principal: "alice".into(),
                catalog: "lake".into(),
                catalog_incarnation: "c1".into(),
                schema: "db".into(),
                table: "docs".into(),
                authorization_revision: 4,
                catalog_revision: 5,
                head_revision: 10,
                snapshot_id: 42,
                head_sha256: [8; 32],
            },
            fingerprint: [9; 32],
            scope: [10; 32],
            root: "s3://bucket/docs".into(),
            slots: vec![Slot {
                kind: 0,
                id: [11; 16],
                uri: "s3://bucket/docs/data/a".into(),
                bytes: 52,
                digest: [12; 32],
                state: 0,
                version: None,
            }],
        }
    }

    fn lance_group() -> Ledger {
        let mut row = ledger();
        row.phase = Phase::LanceWriting;
        row.slots[0].kind = 1;
        row.slots.push(Slot {
            kind: 0,
            id: [13; 16],
            uri: format!("{}/_pangrova/maintenance/{}.rewrite", row.root, uuid(&[6; 16])),
            ..row.slots[0].clone()
        });
        row
    }

    #[test]
    fn lance_requires_a_fresh_start_and_seals_only_the_exact_original_inventory() {
        let group = lance_group();
        assert!(group.advances(None));
        assert!(group.append(&mut Vec::new()).is_ok());
        assert!(group.seal_digest().is_err());
        let mut running = group.clone();
        running.slots[0].state = 1;
        assert!(running.starts_lance_output(&group));
        assert!(!running.starts_lance_output(&running));
        let mut both = running.clone();
        both.slots[1].state = 1;
        assert!(!both.starts_lance_output(&group));
        assert!(both.starts_lance_output(&running));
        let mut foreign = running.clone();
        foreign.group.as_mut().unwrap().attempt = [14; 16];
        assert!(foreign.append(&mut Vec::new()).is_err());
        let mut verified = group;
        for slot in &mut verified.slots {
            slot.version = Some("data-v1".into());
            slot.state = 3;
        }
        let mut sealed = verified.clone();
        sealed.phase = Phase::LanceSealed(verified.seal_digest().unwrap());
        assert!(sealed.advances(Some(&verified)));
        let raw = Cell::Objects(Box::new(sealed.clone()), InstantValue { epoch_second: 17, nano: 300 });
        let bytes = raw.bytes().unwrap();
        assert_eq!(Cell::read(&mut Cursor::new(&bytes)).unwrap(), raw);
        sealed.slots[1].version = Some("foreign".into());
        assert!(sealed.append(&mut Vec::new()).is_err());
    }

    #[test]
    fn lance_metadata_requires_the_original_run_and_transaction_before_manifest() {
        let mut root = lance_group();
        root.group = None;
        root.slots[0].kind = 2;
        root.slots[0].uri = format!("{}/_transactions/42-{}.txn", root.root, uuid(&root.id.run));
        root.slots[1].kind = 3;
        root.slots[1].uri = format!("{}/_pangrova/prepared/{}.manifest", root.root, "a".repeat(64));
        assert!(root.append(&mut Vec::new()).is_ok());
        root.slots[1].state = 1;
        assert!(root.append(&mut Vec::new()).is_err());
        root.slots[0].state = 3;
        root.slots[0].version = Some("ack".into());
        assert!(root.append(&mut Vec::new()).is_ok());
        root.id.run = [19;16];
        assert!(root.append(&mut Vec::new()).is_err());
    }

    #[test]
    fn compaction_reservation_is_bound_to_one_submission_and_version() {
        let start = ledger();
        assert!(start.advances(None));
        let mut first = start.clone();
        first.slots[0].state = 1;
        assert!(first.advances(Some(&start)));
        assert!(!first.advances(Some(&first)));
        let mut ack = first.clone();
        ack.slots[0].state = 2;
        ack.slots[0].version = Some("opaque".into());
        assert!(!ack.advances(Some(&start)));
        assert!(ack.advances(Some(&first)));
        let mut verified = ack.clone();
        verified.slots[0].state = 3;
        assert!(verified.advances(Some(&ack)));
        let mut foreign = verified.clone();
        foreign.slots[0].version = Some("substitute".into());
        assert!(!foreign.advances(Some(&ack)));
        foreign = verified.clone();
        foreign.input.authorization_revision += 1;
        assert!(!foreign.advances(Some(&ack)));
        foreign = verified.clone();
        foreign.group.as_mut().unwrap().attempt = [13; 16];
        assert!(!foreign.advances(Some(&ack)));
        let original = Cell::Objects(
            Box::new(verified),
            InstantValue {
                epoch_second: 123,
                nano: 456000,
            },
        );
        let raw = original.bytes().unwrap();
        assert_eq!(Cell::read(&mut Cursor::new(&raw)).unwrap(), original);
        assert!(Cell::read(&mut Cursor::new(&raw[..raw.len() - 1])).is_err());
    }

    #[test]
    fn compaction_accepts_only_one_metadata_append_and_an_immutable_stage_inventory() {
        let mut row = ledger();
        let slot = row.slots[0].clone();
        let mut metadata = row.clone();
        metadata.group = None;
        metadata.slots.clear();
        assert!(metadata.advances(None));
        assert_ne!(metadata.key(1).unwrap(), row.key(1).unwrap());
        let mut next = metadata.clone();
        next.slots.push(slot);
        assert!(next.advances(Some(&metadata)));
        let mut extra = next.slots[0].clone();
        extra.uri.push('b');
        extra.id = [15; 16];
        next.slots.push(extra.clone());
        assert!(!next.advances(Some(&metadata)));
        let before = row.clone();
        row.slots.push(extra);
        assert!(!row.advances(Some(&before)));
        row.slots[0].uri = "s3://bucket/docs-other/data/a".into();
        assert!(row.append(&mut Vec::new()).is_err());
    }

    #[test]
    fn paimon_recovery_never_restarts_an_issued_writer_or_seals_unverified_output() {
        let mut stage = ledger();
        let mut output = stage.slots.remove(0);
        stage.phase = Phase::Writing;
        assert!(stage.advances(None));
        assert!(!stage.advances(Some(&stage)));
        let mut run = stage.clone();
        run.group = None;
        assert!(!run.advances(None));
        let mut admitted = run.clone();
        admitted.phase = Phase::Admitted;
        assert!(admitted.advances(None));
        assert!(run.advances(Some(&admitted)));
        assert!(!admitted.advances(Some(&run)));
        output.kind = 1;
        let mut reserved = stage.clone();
        reserved.slots.push(output);
        assert!(reserved.advances(Some(&stage)));
        let mut sealed = reserved.clone();
        sealed.phase = Phase::Sealed([20; 32]);
        assert!(!sealed.advances(Some(&reserved)));
        assert!(sealed.append(&mut Vec::new()).is_err());
        let mut verified = reserved;
        verified.slots[0].state = 3;
        verified.slots[0].version = Some("immutable".into());
        sealed.slots.clone_from(&verified.slots);
        assert!(sealed.advances(Some(&verified)));
        assert!(!sealed.advances(Some(&sealed)));
        assert!(!verified.advances(Some(&sealed)));
        let mut other = sealed.clone();
        other.input.head_revision += 1;
        assert!(!other.advances(Some(&verified)));
        let mut raw = Vec::new();
        sealed.append(&mut raw).unwrap();
        assert_eq!(Ledger::read(&mut Cursor::new(&raw)).unwrap(), sealed);
    }

    #[test]
    fn compaction_tail_requires_a_new_epoch_and_original_run_coordinates() {
        let row = ledger();
        let mut lease = Claim {
            attempt: [23; 16],
            epoch: row.id.epoch,
        };
        assert!(Claim::append(&mut Vec::new(), Some(lease), &row.id).is_err());
        lease.epoch += 1;
        let mut p = Vec::new();
        Claim::append(&mut p, Some(lease), &row.id).unwrap();
        assert_eq!(Claim::read(&mut Cursor::new(&p)).unwrap(), Some(lease));
        lease.attempt = row.id.run;
        assert!(Claim::append(&mut Vec::new(), Some(lease), &row.id).is_err());
    }
}

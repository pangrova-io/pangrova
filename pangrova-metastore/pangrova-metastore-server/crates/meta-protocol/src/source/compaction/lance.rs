// SPDX-License-Identifier: Apache-2.0
//! Ordinary Lance compaction keeps the original target and two distinct
//! physical assignments. No content is projected from a provider listing.
use super::*;
use crate::{command::read_frame, source::publication::SourceHead, worker::WorkerIdentity};
use objects::{Ledger, Phase};
type Result<T> = std::result::Result<T, CodecError>;
fn check(ok: bool) -> Result<()> {
    ok.then_some(()).ok_or(CodecError::Inconsistent)
}

impl Ledger {
    /// A fresh permission is specific to a single previously reserved object.
    /// A validation or a replay of an already entered write cannot recreate it.
    pub fn starts_lance_output(&self, old: &Self) -> bool {
        self.phase == Phase::LanceWriting
            && self.advances(Some(old))
            && self
                .slots
                .iter()
                .zip(&old.slots)
                .any(|(current, original)| current.state == 1 && original.state == 0)
    }

    pub fn seal_digest(&self) -> Result<Hash> {
        check(self.phase == Phase::LanceWriting && self.slots.iter().all(|s| s.state == 3))?;
        let mut bytes = Vec::new();
        self.append(&mut bytes)?;
        Ok(sha256(&bytes))
    }
    pub(super) fn check_lance_slots(&self) -> Result<()> {
        if let Phase::LanceSealed(hash) = self.phase {
            let mut unsealed = self.clone();
            unsealed.phase = Phase::LanceWriting;
            check(unsealed.seal_digest()? == hash)?;
        }
        check(self.slots.iter().all(|s| s.bytes > 0))?;
        if let Some(group) = &self.group {
            let result = format!(
                "{}/_pangrova/maintenance/{}.rewrite",
                self.root,
                uuid(&group.attempt)
            );
            let prefix = format!("{}/data/", self.root);
            check(
                (2..=60).contains(&self.slots.len())
                    && self.slots.iter().filter(|s| s.kind == 0).count() == 1
                    && self.slots.iter().all(|s| match s.kind {
                        0 => s.uri == result,
                        1 => s.uri.starts_with(&prefix),
                        _ => false,
                    }),
            )?;
        } else {
            check(
                self.id.ordinal == 0
                    && self.slots.len()
                        == if self.phase == Phase::LanceAdmitted {
                            0
                        } else {
                            2
                        },
            )?;
            if let Some(tx) = self.slots.first() {
                check(
                    tx.kind == 2
                        && tx.uri
                            == format!(
                                "{}/_transactions/{}-{}.txn",
                                self.root,
                                self.input.snapshot_id,
                                uuid(&self.id.run)
                            )
                        && tx.bytes <= 8 * 1024 * 1024,
                )?;
                if let Some(manifest) = self.slots.get(1) {
                    check(
                        manifest.kind == 3
                            && (manifest.state == 0 || tx.state == 3)
                            && manifest.bytes <= 8 * 1024 * 1024 - tx.bytes
                            && manifest
                                .uri
                                .strip_prefix(&format!("{}/_pangrova/prepared/", self.root))
                                .and_then(|s| s.strip_suffix(".manifest"))
                                .is_some_and(|h| {
                                    h.len() == 64
                                        && h.bytes()
                                            .all(|v| v.is_ascii_digit() || matches!(v, b'a'..=b'f'))
                                }),
                    )?;
                }
            }
        }
        Ok(())
    }
}

fn prefix(g: u64, n: u8) -> Result<Vec<u8>> {
    let mut p = generation_prefix(g)?;
    p.extend([TAG, 1]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    p.push(n);
    Ok(p)
}
pub fn part_key(g: u64, id: &PageId, part: u32) -> Result<Vec<u8>> {
    check(part <= 3 && id.ordinal == 0)?;
    let mut p = prefix(g, 14)?;
    id.append(&mut p)?;
    p.push(part as u8);
    Ok(p)
}
pub fn published_key(g: u64, table: Id, execution: &str) -> Result<Vec<u8>> {
    check(table != [0; 16] && !execution.is_empty())?;
    let mut p = prefix(g, 15)?;
    p.extend(table);
    framed(&mut p, execution.as_bytes())?;
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Published {
    pub id: PageId,
    pub parent: Hash,
    pub head: SourceHead,
    pub groups: u64,
    pub members: u64,
    pub membership: Hash,
    pub retained: Vec<u8>,
}
impl Published {
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        published_key(g, self.id.table, &uuid(&self.id.run))
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        check(
            self.id.ordinal == 0
                && self.id.table == self.head.source.table_uuid()?
                && self
                    .head
                    .ordinary
                    .as_ref()
                    .is_some_and(|r| r.execution == uuid(&self.id.run))
                && self.groups > 0
                && (1..=256).contains(&self.members)
                && self.retained.len() <= 32
                && self.retained.last() != Some(&0),
        )?;
        require_hash(&self.parent)?;
        require_hash(&self.membership)?;
        self.id.append(p)?;
        p.extend(self.parent);
        self.head.append(p)?;
        p.extend(self.groups.to_be_bytes());
        p.extend(self.members.to_be_bytes());
        p.extend(self.membership);
        framed(p, &self.retained)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            id: PageId::read(r)?,
            parent: hash(r)?,
            head: SourceHead::read(r)?,
            groups: r.u64()?,
            members: r.u64()?,
            membership: hash(r)?,
            retained: read_frame(r, 32)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    pub admission: Hash,
    pub settled: Hash,
    pub intent: Hash,
    pub started: InstantValue,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Target {
    pub worker: WorkerIdentity,
    pub endpoint: String,
}

fn text(r: &mut Cursor<'_>) -> Result<String> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}

impl Target {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.worker.validate()?;
        check(
            self.endpoint.starts_with("https://")
                && self
                    .endpoint
                    .ends_with("/v1/task/maintenance/lance-finalization")
                && !self.endpoint.contains(['?', '#', '@']),
        )?;
        for v in [
            &self.worker.worker_id,
            &self.worker.admission_domain_id,
            &self.worker.incarnation_id,
            &self.endpoint,
        ] {
            check(v.len() <= 1024 && !v.chars().any(char::is_control))?;
            framed(p, v.as_bytes())?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            worker: WorkerIdentity {
                worker_id: text(r)?,
                admission_domain_id: text(r)?,
                incarnation_id: text(r)?,
            },
            endpoint: text(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pair {
    pub producer: Target,
    pub observer: Target,
    pub acquired: InstantValue,
    pub expires: InstantValue,
    pub epoch: u64,
    pub deadline_ms: u64,
    pub producer_read: u64,
    pub observer_read: u64,
    pub memory: u64,
}
impl Pair {
    pub fn deadline(&self) -> InstantValue {
        InstantValue {
            epoch_second: (self.deadline_ms / 1000) as i64,
            nano: (self.deadline_ms % 1000) as u32 * 1_000_000,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.producer.append(p)?;
        self.observer.append(p)?;
        check(
            self.producer.worker.worker_id != self.observer.worker.worker_id
                && self.producer.worker.incarnation_id != self.observer.worker.incarnation_id
                && self.producer.endpoint != self.observer.endpoint
                && self.acquired < self.deadline()
                && self.deadline() <= self.expires,
        )?;
        self.acquired.validate()?;
        self.expires.validate()?;
        self.acquired.append(p);
        self.expires.append(p);
        for n in [
            self.epoch,
            self.deadline_ms,
            self.producer_read,
            self.observer_read,
            self.memory,
        ] {
            check((1..=i64::MAX as u64).contains(&n))?;
            p.extend(n.to_be_bytes());
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            producer: Target::read(r)?,
            observer: Target::read(r)?,
            acquired: InstantValue::read(r)?,
            expires: InstantValue::read(r)?,
            epoch: r.u64()?,
            deadline_ms: r.u64()?,
            producer_read: r.u64()?,
            observer_read: r.u64()?,
            memory: r.u64()?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Closure {
    pub retained: Vec<u8>,
    pub membership: Hash,
}
impl Closure {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        check(self.retained.len() <= 32 && self.retained.last() != Some(&0))?;
        framed(p, &self.retained)?;
        require_hash(&self.membership)?;
        p.extend(self.membership);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            retained: read_frame(r, 32)?,
            membership: hash(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Join {
    pub report: Hash,
    pub digest: Hash,
    pub evidence: Vec<u8>,
    pub closure: Option<Closure>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issue {
    pub pair: Pair,
    pub invocation: String,
    pub request: Hash,
    pub seal: Hash,
    pub joined: Option<Join>,
}
impl Issue {
    fn append(&self, p: &mut Vec<u8>, observer: bool) -> Result<()> {
        self.pair.append(p)?;
        check(
            self.invocation.len() == 32
                && self
                    .invocation
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        )?;
        framed(p, self.invocation.as_bytes())?;
        require_hash(&self.request)?;
        require_hash(&self.seal)?;
        p.extend(self.request);
        p.extend(self.seal);
        if let Some(j) = &self.joined {
            check(
                !j.evidence.is_empty()
                    && j.evidence.len() <= 48 * 1024
                    && observer == j.closure.is_some(),
            )?;
            p.push(2);
            require_hash(&j.digest)?;
            p.extend(j.digest);
            require_hash(&j.report)?;
            p.extend(j.report);
            framed(p, &j.evidence)?;
            if let Some(c) = &j.closure {
                c.append(p)?
            }
        } else {
            p.push(1)
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, observer: bool) -> Result<Self> {
        let pair = Pair::read(r)?;
        let invocation = text(r)?;
        let request = hash(r)?;
        let seal = hash(r)?;
        let joined = match r.u8()? {
            1 => None,
            2 => Some(Join {
                digest: hash(r)?,
                report: hash(r)?,
                evidence: read_frame(r, 48 * 1024)?,
                closure: if observer {
                    Some(Closure::read(r)?)
                } else {
                    None
                },
            }),
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            pair,
            invocation,
            request,
            seal,
            joined,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Adoption {
    pub intent: Hash,
    pub payload: Hash,
    pub rows: u64,
    pub observed: Hash,
    pub closure: Closure,
    pub inputs: u64,
    pub outputs: u64,
    pub after: String,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Value {
    Reserve(Reservation),
    Producer(Box<Issue>),
    Observer(Box<Issue>),
    Adopt(Adoption),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub id: PageId,
    pub value: Value,
}
impl Record {
    pub fn part(&self) -> u8 {
        match self.value {
            Value::Reserve(_) => 0,
            Value::Producer(_) => 1,
            Value::Observer(_) => 2,
            Value::Adopt(_) => 3,
        }
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        part_key(g, &self.id, self.part() as u32)
    }
    pub fn issued(&self) -> bool {
        matches!(&self.value, Value::Producer(issue)|Value::Observer(issue) if issue.joined.is_none())
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        let start = p.len();
        check(self.id.ordinal == 0)?;
        self.id.append(p)?;
        p.push(self.part());
        match &self.value {
            Value::Reserve(r) => {
                for h in [r.admission, r.settled, r.intent] {
                    require_hash(&h)?;
                    p.extend(h);
                }
                r.started.validate()?;
                r.started.append(p);
            }
            Value::Producer(i) => i.append(p, false)?,
            Value::Observer(i) => i.append(p, true)?,
            Value::Adopt(a) => {
                for h in [a.intent, a.payload, a.observed] {
                    require_hash(&h)?;
                }
                check((1..=i64::MAX as u64).contains(&a.rows))?;
                p.extend(a.intent);
                p.extend(a.payload);
                p.extend(a.rows.to_be_bytes());
                p.extend(a.observed);
                a.closure.append(p)?;
                check(
                    a.inputs > 0 && a.outputs > 0 && !a.after.is_empty() && a.after.len() <= 1024,
                )?;
                p.extend(a.inputs.to_be_bytes());
                p.extend(a.outputs.to_be_bytes());
                framed(p, a.after.as_bytes())?;
            }
        }
        check(p.len() - start <= 60 * 1024)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let id = PageId::read(r)?;
        let value = match r.u8()? {
            0 => Value::Reserve(Reservation {
                admission: hash(r)?,
                settled: hash(r)?,
                intent: hash(r)?,
                started: InstantValue::read(r)?,
            }),
            1 => Value::Producer(Box::new(Issue::read(r, false)?)),
            2 => Value::Observer(Box::new(Issue::read(r, true)?)),
            3 => Value::Adopt(Adoption {
                intent: hash(r)?,
                payload: hash(r)?,
                rows: r.u64()?,
                observed: hash(r)?,
                closure: Closure::read(r)?,
                inputs: r.u64()?,
                outputs: r.u64()?,
                after: text(r)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        let rec = Self { id, value };
        rec.append(&mut Vec::new())?;
        Ok(rec)
    }
}

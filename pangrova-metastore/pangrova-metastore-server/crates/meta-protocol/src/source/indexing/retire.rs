// SPDX-License-Identifier: Apache-2.0
//! Deterministic physical reclamation ledger. Inputs must come from the original authenticated
//! DROP/Generation rows. An in-progress reservation never means absent; a receipt for one
//! object never seals the rest of the family. No URI or provider key can redirect this cursor.
pub mod authority;
pub mod command;
pub mod discovery;
use super::*;
type Hash = [u8; 32];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Coordinates {
    pub tenant: String,
    pub id: build::Id,
    pub drop: u64,
    pub issued: u64,
    pub published: u64,
    pub original: Hash,
    pub manifest: Hash,
    pub transcript: Hash,
}
impl Coordinates {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        field(p, &self.tenant, 256)?;
        self.id.append(p)?;
        if !(0 < self.issued && self.issued < self.published && self.published < self.drop) {
            return Err(CodecError::Inconsistent);
        }
        for v in [self.issued, self.published, self.drop] {
            p.extend(v.to_be_bytes());
        }
        for h in [&self.original, &self.manifest, &self.transcript] {
            require_hash(h)?;
            p.extend(h);
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: text(r, 256)?,
            id: build::Id::read(r)?,
            issued: r.u64()?,
            published: r.u64()?,
            drop: r.u64()?,
            original: hash(r)?,
            manifest: hash(r)?,
            transcript: hash(r)?,
        })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Grade {
    AfterDelete,
    AlreadyAbsent,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reason {
    NoSuchKey,
    NoSuchVersion,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Position {
    pub rank: u16,
    pub object: u8,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    pub coordinates: Coordinates,
    pub at: Position,
    pub total: u16,
    pub width: u8,
    pub object_sha256: Hash,
    pub authority: Hash,
    pub started: u64,
}
impl Reservation {
    fn valid(&self) -> Result<(), CodecError> {
        if !(2..=4096).contains(&self.total)
            || self.at.rank >= self.total
            || !(1..=3).contains(&self.width)
            || self.at.object >= self.width
            || self.started <= self.coordinates.drop
        {
            return Err(CodecError::Bounds);
        }
        require_hash(&self.authority)?;
        require_hash(&self.object_sha256)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.valid()?;
        self.coordinates.append(p)?;
        p.extend(self.at.rank.to_be_bytes());
        p.push(self.at.object);
        p.extend(self.total.to_be_bytes());
        p.push(self.width);
        p.extend(self.object_sha256);
        p.extend(self.authority);
        p.extend(self.started.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            coordinates: Coordinates::read(r)?,
            at: Position {
                rank: r.u16()?,
                object: r.u8()?,
            },
            total: r.u16()?,
            width: r.u8()?,
            object_sha256: hash(r)?,
            authority: hash(r)?,
            started: r.u64()?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Recorded {
    pub reservation: Reservation,
    pub grade: Grade,
    pub reason: Reason,
    pub witnessed: u64,
    pub at: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Progress {
    pub coordinates: Coordinates,
    pub total: u16,
    pub next: Position,
    pub last: u64,
    pub seal: Option<u64>,
}
impl Progress {
    pub fn initial(coordinates: Coordinates, total: u16) -> Result<Self, CodecError> {
        let o = Self {
            last: coordinates.drop,
            coordinates,
            total,
            next: Position { rank: 0, object: 0 },
            seal: None,
        };
        o.check()?;
        Ok(o)
    }
    fn check(&self) -> Result<(), CodecError> {
        self.coordinates.append(&mut Vec::new())?;
        if !(2..=4096).contains(&self.total)
            || self.next.rank > self.total
            || self.next.object >= 3
            || self.next.rank == self.total && self.next.object != 0
            || self.last < self.coordinates.drop
            || self
                .seal
                .is_some_and(|n| n != self.last || self.next.rank != self.total)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// A caller cannot skip an intermediate reduction output, start at a later rank, or resume after seal.
    pub fn allows(&self, r: &Reservation) -> Result<bool, CodecError> {
        self.check()?;
        r.valid()?;
        Ok(self.seal.is_none()
            && self.next.rank < self.total
            && self.next == r.at
            && self.coordinates == r.coordinates
            && self.total == r.total
            && r.started > self.last)
    }
    /// Caller must check that the stored reservation (not merely its position) equals the selected original
    /// and that each object/grade/reason is from the actual qualified provider.
    pub fn record(&self, r: &Recorded) -> Result<Self, CodecError> {
        if !self.allows(&r.reservation)? || r.witnessed <= r.reservation.started {
            return Err(CodecError::Inconsistent);
        }
        r.at.validate()?;
        let mut o = self.clone();
        o.last = r.witnessed;
        if o.next.object + 1 == r.reservation.width {
            o.next.rank += 1;
            o.next.object = 0;
        } else {
            o.next.object += 1;
        }
        o.check()?;
        Ok(o)
    }
    pub fn seal(&self, n: u64) -> Result<Self, CodecError> {
        self.check()?;
        if self.seal.is_some() || self.next.rank != self.total || n <= self.last {
            return Err(CodecError::Inconsistent);
        }
        let mut o = self.clone();
        o.last = n;
        o.seal = Some(n);
        o.check()?;
        Ok(o)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Progress(Progress),
    Reserved(Reservation),
    Recorded(Recorded),
}
impl Cell {
    pub fn coordinates(&self) -> &Coordinates {
        match self {
            Self::Progress(v) => &v.coordinates,
            Self::Reserved(v) => &v.coordinates,
            Self::Recorded(v) => &v.reservation.coordinates,
        }
    }
    pub fn slot_key(g:u64,c:&Coordinates,pos:Option<&Position>)->Result<Vec<u8>,CodecError>{
        let mut p=generation_prefix(g)?;p.extend([build::TAG,if pos.is_some(){14}else{13}]);
        framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;field(&mut p,&c.tenant,256)?;c.id.append(&mut p)?;
        if let Some(v)=pos{p.extend(v.rank.to_be_bytes());p.push(v.object);}Ok(p)
    }
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{Self::slot_key(g,self.coordinates(),match self{
        Self::Progress(_)=>None,Self::Reserved(x)=>Some(&x.at),Self::Recorded(x)=>Some(&x.reservation.at)})}
    pub fn revision(&self) -> u64 {
        match self {
            Self::Progress(x) => x.last,
            Self::Reserved(x) => x.started,
            Self::Recorded(x) => x.witnessed,
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Progress(s) => {
                s.check()?;
                p.push(0);
                s.coordinates.append(p)?;
                p.extend(s.total.to_be_bytes());
                p.extend(s.next.rank.to_be_bytes());
                p.push(s.next.object);
                p.extend(s.last.to_be_bytes());
                p.push(u8::from(s.seal.is_some()));
            }
            Self::Reserved(s) => {
                p.push(1);
                s.append(p)?;
            }
            Self::Recorded(s) => {
                if s.witnessed <= s.reservation.started {
                    return Err(CodecError::Inconsistent);
                }
                p.push(2);
                s.reservation.append(p)?;
                p.push(match s.grade {
                    Grade::AfterDelete => 1,
                    Grade::AlreadyAbsent => 2,
                });
                p.push(match s.reason {
                    Reason::NoSuchKey => 1,
                    Reason::NoSuchVersion => 2,
                });
                p.extend(s.witnessed.to_be_bytes());
                s.at.validate()?;
                s.at.append(p);
            }
        };
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let x = match r.u8()? {
            0 => {
                let coordinates = Coordinates::read(r)?;
                let total = r.u16()?;
                let next = Position {
                    rank: r.u16()?,
                    object: r.u8()?,
                };
                let last = r.u64()?;
                let seal = match r.u8()? {
                    0 => None,
                    1 => Some(last),
                    _ => return Err(CodecError::Kind),
                };
                Self::Progress(Progress {
                    coordinates,
                    total,
                    next,
                    last,
                    seal,
                })
            }
            1 => Self::Reserved(Reservation::read(r)?),
            2 => Self::Recorded(Recorded {
                reservation: Reservation::read(r)?,
                grade: match r.u8()? {
                    1 => Grade::AfterDelete,
                    2 => Grade::AlreadyAbsent,
                    _ => return Err(CodecError::Kind),
                },
                reason: match r.u8()? {
                    1 => Reason::NoSuchKey,
                    2 => Reason::NoSuchVersion,
                    _ => return Err(CodecError::Kind),
                },
                witnessed: r.u64()?,
                at: InstantValue::read(r)?,
            }),
            _ => return Err(CodecError::Kind),
        };
        x.append(&mut Vec::new())?;
        Ok(x)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_replacement_or_partial_native_output_cannot_seal_or_advance_the_original_cursor() {
        let c = Coordinates {
            tenant: "tenant".into(),
            id: build::Id {
                index: [1; 16],
                generation: 3,
            },
            drop: 10,
            issued: 2,
            published: 8,
            original: [1; 32],
            manifest: [2; 32],
            transcript: [3; 32],
        };
        let mut p = Progress::initial(c.clone(), 2).unwrap();
        let slot = |n: u16, k: u8, w: u8, at: u64| Reservation {
            coordinates: c.clone(),
            at: Position { rank: n, object: k },
            width: w,
            total: 2,
            object_sha256: [4 + k; 32],
            authority: [6; 32],
            started: at,
        };
        let mut wrong = slot(0, 0, 3, 11);
        wrong.coordinates.manifest = [9; 32];
        assert_eq!(p.allows(&wrong), Ok(false));
        assert_eq!(p.allows(&slot(0, 1, 3, 11)), Ok(false));
        assert_eq!(p.allows(&slot(1, 0, 1, 11)), Ok(false));
        assert!(p.seal(11).is_err());
        for (i, (n, k, width)) in [(0, 0, 3), (0, 1, 3), (0, 2, 3), (1, 0, 1)]
            .into_iter()
            .enumerate()
        {
            let at = 11 + (i as u64) * 2;
            let s = slot(n, k, width, at);
            let absent = Recorded {
                reservation: s,
                grade: if i == 1 {
                    Grade::AlreadyAbsent
                } else {
                    Grade::AfterDelete
                },
                reason: if i == 1 {
                    Reason::NoSuchKey
                } else {
                    Reason::NoSuchVersion
                },
                witnessed: at + 1,
                at: InstantValue {
                    epoch_second: 500,
                    nano: 0,
                },
            };
            let cell = Cell::Recorded(absent.clone());
            let mut bytes = vec![];
            cell.append(&mut bytes).unwrap();
            let mut r = Cursor::new(&bytes);
            assert_eq!(Cell::read(&mut r).unwrap(), cell);
            r.finish().unwrap();
            assert_eq!(
                cell.key(1).unwrap(),
                Cell::Reserved(absent.reservation.clone()).key(1).unwrap()
            );
            p = p.record(&absent).unwrap();
            assert!(p.record(&absent).is_err());
            if n == 0 {
                assert!(p.seal(at + 2).is_err());
            }
        }
        let seal = p.seal(19).unwrap();
        assert_eq!(seal.seal, Some(19));
        assert!(seal.seal(20).is_err());
        assert_ne!(
            Cell::Progress(seal).key(1).unwrap(),
            Cell::Reserved(slot(1, 0, 1, 20)).key(1).unwrap()
        );
    }
}

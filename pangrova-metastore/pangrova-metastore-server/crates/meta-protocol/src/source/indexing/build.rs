// SPDX-License-Identifier: Apache-2.0
//! Scalar work ownership is local to one issued (index UUID, generation).
//! Losing a heartbeat cannot drop a replacement or authorize publication.
use super::custody::{MAX_OBJECTS, Slot};
use super::publication::Mapping;
use super::*;
use crate::root::directory::RootActorRole;

pub const TAG: u8 = 113;
type Result<T> = std::result::Result<T, CodecError>;
type Hash = [u8; 32];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Id {
    pub index: [u8; 16],
    pub generation: u32,
}
impl Id {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.index == [0; 16] || self.generation > i32::MAX as u32 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.index);
        p.extend(self.generation.to_be_bytes());
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            index: bytes(r)?,
            generation: r.u32()?,
        })
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>> {
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        self.append(&mut p)?;
        Ok(p)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Owner {
    pub coordinator: String,
    pub incarnation: String,
    pub certificate: Hash,
    pub enrollment: u64,
    pub attempt: String,
}
impl Owner {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        field(p, &self.coordinator, 512)?;
        field(p, &self.incarnation, 256)?;
        require_hash(&self.certificate)?;
        p.extend(self.certificate);
        if self.enrollment == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.enrollment.to_be_bytes());
        field(p, &self.attempt, 512)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            coordinator: text(r, 512)?,
            incarnation: text(r, 256)?,
            certificate: hash(r)?,
            enrollment: r.u64()?,
            attempt: text(r, 512)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Claim {
    pub owner: Owner,
    pub heartbeat: InstantValue,
    pub reserved: u32,
    pub sealed: u32,
    pub last_object: Option<[u8; 16]>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Build {
    pub id: Id,
    pub target: ManagedTableTarget,
    pub root: Hash,
    pub principal: String,
    pub definition: Definition,
    pub claim: Option<Claim>,
    pub grant: Option<super::rebuild::Grant>,
}
impl Build {
    pub fn issued(i: &super::Intent, root: Hash) -> Option<Self> {
        let definition = i.definition.as_ref()?;
        if matches!(definition.kind, 2 | 11) {
            return None;
        }
        Some(Self {
            id: Id {
                index: i.index_id,
                generation: i.generation,
            },
            target: i.target.clone(),
            root,
            principal: i.principal.clone(),
            definition: definition.clone(),
            claim: None,
            grant: None,
        })
    }
    pub fn matches(&self, d: &Directory) -> bool {
        d.root_sha256 == self.root
            && d.target.tenant == self.target.tenant
            && d.target.catalog == self.target.catalog
            && d.target.catalog_incarnation == self.target.catalog_incarnation
            && d.target.table_uuid == self.target.table_uuid
            && d.rows.iter().any(|r| {
                r.identity.index_id == self.id.index
                    && r.identity.generation >= self.id.generation
                    && r.definition.kind == self.definition.kind
                    && r.definition.name == self.definition.name
                    && r.definition.columns == self.definition.columns
                    && r.definition.properties == self.definition.properties
                    && (r.identity.generation != self.id.generation
                        || r.definition == self.definition && r.principal == self.principal)
            })
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.id.append(p)?;
        self.target.append(p)?;
        require_hash(&self.root)?;
        p.extend(self.root);
        field(p, &self.principal, 1024)?;
        if matches!(self.definition.kind, 2 | 11) {
            return Err(CodecError::Inconsistent);
        }
        self.definition.append(p)?;
        p.push(u8::from(self.claim.is_some()) | u8::from(self.grant.is_some()) << 1);
        if let Some(grant)=&self.grant {grant.append(p)?;}

        if let Some(c) = &self.claim {
            c.owner.append(p)?;
            c.heartbeat.validate()?;
            c.heartbeat.append(p);
            if c.reserved > 0 || c.sealed > 0 {
                if c.sealed > c.reserved || c.reserved > MAX_OBJECTS {
                    return Err(CodecError::Bounds);
                }
                p.extend(c.reserved.to_be_bytes());
                p.extend(c.sealed.to_be_bytes());
                p.extend(c.last_object.ok_or(CodecError::Inconsistent)?);
            } else if c.last_object.is_some() {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let id=Id::read(r)?;
        let target=ManagedTableTarget::read(r)?;
        let root=hash(r)?;
        let principal=text(r,1024)?;
        let definition=Definition::read(r)?;
        let flags=r.u8()?;
        if flags>3 {return Err(CodecError::Kind);}
        let grant=if flags&2!=0 {Some(super::rebuild::Grant::read(r)?)} else {None};
        Ok(Self {
            id,target,root,principal,definition,grant,
            claim: match flags&1 {
                0 => None,
                1 => {
                    let owner = Owner::read(r)?;
                    let heartbeat = InstantValue::read(r)?;
                    let (reserved, sealed, last_object) = if r.rest.is_empty() {
                        (0, 0, None)
                    } else {
                        (r.u32()?, r.u32()?, Some(bytes(r)?))
                    };
                    Some(Claim {
                        owner,
                        heartbeat,
                        reserved,
                        sealed,
                        last_object,
                    })
                }
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Acquire,
    Heartbeat,
    Release,
    Inspect,
    Reserve(Slot),
    Seal(Mapping),
    ReservePin(super::pin::Source),
    HoldPin,
    CoverPin(super::pin::Coverage),
    DrainPin,
    StartObject(
        Slot,
        super::remote::Route,
        crate::object::ImmutableObjectTarget,
    ),
    AckObject(Slot, crate::object::ImmutableObjectRef),
    SealObject(Mapping),
    ReconcileCommit(super::rebuild::Reconcile),
    Retire(Box<super::retire::command::Command>),
    CommittedText(Box<super::native::committed::Request>),
    StartReference(Box<super::reference::Draft>),
    VerifyReference(Box<super::reference::observation::Witness>),
    AckReference { attach: bool, draft: Hash, started_at: u64, original: crate::object::ImmutableObjectRef },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub id: Id,
    pub owner: Owner,
    pub action: Action,
    pub nonce: [u8; 16],
}
impl Intent {
    pub fn opcode(&self)->u8{
        match self.action {
            Action::Acquire => 1,
            Action::Heartbeat => 2,
            Action::Release => 3,
            Action::Inspect => 4,
            Action::Reserve(_) => 5,
            Action::Seal(_) => 6,
            Action::ReservePin(_) => 7,
            Action::HoldPin => 8,
            Action::DrainPin => 9,
            Action::CoverPin(_) => 10,
            Action::StartObject(..) => 11,
            Action::AckObject(..) => 12,
            Action::SealObject(_) => 13,
            Action::ReconcileCommit(_) => 14,
            Action::Retire(ref v)=>v.opcode(),
            Action::CommittedText(_)=>21,
            Action::StartReference(_) => 15,
            Action::AckReference{..} => 16,
            Action::VerifyReference(_) => 17,
        }
    }
    /// Authenticate the exact action14 original a maintenance reader asks to resume.
    pub fn decode_reconcile(body: &[u8]) -> Result<Self> {
        if body.len() > 2048 { return Err(CodecError::Bounds); }
        let mut r=Cursor {rest:body};
        let value=Self::read(&mut r)?;
        let mut canonical=Vec::new();
        value.append(&mut canonical)?;
        if !matches!(value.action,Action::ReconcileCommit(_)) || canonical!=body || !r.rest.is_empty() {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
    pub fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        if let Action::VerifyReference(w)=&self.action {
            return (RootActorRole::Coordinator,w.observer.certificate_sha256,Some(w.observer.enrollment_revision));
        }
        (
            RootActorRole::Coordinator,
            self.owner.certificate,
            Some(self.owner.enrollment),
        )
    }
    pub fn digest(&self) -> Result<Hash> {
        let mut p = b"PANGROVA-INDEX-BUILD-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        self.id.append(p)?;
        self.owner.append(p)?;
        p.push(self.opcode());
        if self.nonce == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.nonce);
        match &self.action {
            Action::StartReference(d) => d.append(p)?,
            Action::VerifyReference(w) => w.append(p)?,
            Action::AckReference{attach,draft,started_at,original} => {
                require_hash(draft)?; if *started_at==0{return Err(CodecError::Bounds)}
                p.push(u8::from(*attach));p.extend(draft);p.extend(started_at.to_be_bytes());
                original.append(p,super::reference::MAX)?;
            }
            Action::CommittedText(v)=>v.append(p)?,
            Action::ReconcileCommit(proof) => proof.append(p)?,
            Action::Retire(v)=>{if v.select.id!=self.id||v.select.owner!=self.owner{return Err(CodecError::Inconsistent);}v.append(p)?;},
            Action::Reserve(slot) => slot.append(p)?,
            Action::Seal(mapping) if mapping.original.is_none() => mapping.append(p)?,
            Action::SealObject(mapping) if mapping.original.is_some() => mapping.append(p)?,
            Action::Seal(_) | Action::SealObject(_) => return Err(CodecError::Inconsistent),
            Action::StartObject(slot, route, target) => {
                slot.append(p)?;
                super::remote::requires_target(&slot.artifact, target)?;
                route.append(p)?;
                target.append(p, super::remote::MAX_BYTES)?;
            }
            Action::AckObject(slot, original) => {
                slot.append(p)?;
                super::remote::requires_original(
                    &slot.artifact,
                    original,
                    original.size_bytes as u64,
                    &original.content_sha256,
                )?;
                original.append(p, super::remote::MAX_BYTES)?;
            }
            Action::ReservePin(source) => source.append(p)?,
            Action::CoverPin(proof) => proof.append(p)?,
            _ => (),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let id = Id::read(r)?;
        let owner = Owner::read(r)?;
        let action = r.u8()?;
        let nonce = bytes(r)?;
        let action = match action {
            1 => Action::Acquire,
            2 => Action::Heartbeat,
            3 => Action::Release,
            4 => Action::Inspect,
            5 => Action::Reserve(Slot::read(r)?),
            6 => Action::Seal(Mapping::read(r)?),
            7 => Action::ReservePin(super::pin::Source::read(r)?),
            8 => Action::HoldPin,
            9 => Action::DrainPin,
            10 => Action::CoverPin(super::pin::Coverage::read(r)?),
            11 => Action::StartObject(
                Slot::read(r)?,
                super::remote::Route::read(r)?,
                crate::object::ImmutableObjectTarget::read(r, super::remote::MAX_BYTES)?,
            ),
            12 => Action::AckObject(
                Slot::read(r)?,
                crate::object::ImmutableObjectRef::read(r, super::remote::MAX_BYTES)?,
            ),
            13 => Action::SealObject(Mapping::read(r)?),
            14 => Action::ReconcileCommit(super::rebuild::Reconcile::read(r)?),
            21=>Action::CommittedText(Box::new(super::native::committed::Request::read(r)?)),
            n @ 18..=20 => Action::Retire(Box::new(super::retire::command::Command::read(r,n)?)),
            17 => Action::VerifyReference(Box::new(super::reference::observation::Witness::read(r)?)),
            15 => Action::StartReference(Box::new(super::reference::Draft::read(r)?)),
            16 => Action::AckReference{attach:match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::Kind)},draft:hash(r)?,started_at:r.u64()?,
                original:crate::object::ImmutableObjectRef::read(r,super::reference::MAX)?},
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            id,
            owner,
            action,
            nonce,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Outcome {
    pub operation: Hash,
    pub accepted: bool,
    pub heartbeat: Option<InstantValue>,
}
impl Outcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        require_hash(&self.operation)?;
        p.extend(self.operation);
        p.push(u8::from(self.accepted));
        p.push(u8::from(self.heartbeat.is_some()));
        if let Some(time) = self.heartbeat {
            if !self.accepted {
                return Err(CodecError::Inconsistent);
            }
            time.validate()?;
            time.append(p);
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            operation: hash(r)?,
            accepted: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Kind),
            },
            heartbeat: match r.u8()? {
                0 => None,
                1 => Some(InstantValue::read(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}


/// Only operations on a still-held scalar claim return its real heartbeat. A commit launch
/// or immutable provider retirement never acquires that claim (and must not invent one).
pub fn receipt_shape(op:u8,accepted:bool,present:bool)->bool{
    match op{
        1|2|4..=13|15..=17=>present==accepted,
        3|14|18..=21=>!present,
        _=>false,
    }
}
#[cfg(test)]
mod original_receipt_tests{
    use super::receipt_shape;
    #[test]
    fn original_commit_and_exact_retirement_do_not_own_a_scalar_claim(){
        for n in [3,14,18,19,20,21]{assert!(receipt_shape(n,true,false));assert!(!receipt_shape(n,true,true));}
        for n in [1,2,4,5,6,7,8,9,10,11,12,13,15,16,17]{assert!(receipt_shape(n,true,true));assert!(!receipt_shape(n,true,false));}
        for n in 1..=21{assert!(receipt_shape(n,false,false));assert!(!receipt_shape(n,false,true));}
        for n in [0,22,255]{assert!(!receipt_shape(n,true,false));}
    }
}

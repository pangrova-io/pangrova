// SPDX-License-Identifier: Apache-2.0
//! A page ordinal is selected by the server, never a client-proposed split.
use super::*;
use crate::command::InstantValue;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lease {
    pub owner: DdlExecutionOwner,
    pub grant: Hash,
    pub epoch: u64,
    pub id: String,
    pub position: u16,
    pub fence: u64,
    pub until: InstantValue,
}

impl Lease {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.grant == [0; 32]
            || self.epoch == 0
            || self.epoch > i64::MAX as u64
            || usize::from(self.position) >= MAX_PAGES
            || self.fence > i64::MAX as u64
            || execution_selector(&self.owner.execution_id).is_none()
        {
            return Err(CodecError::Bounds);
        }
        self.owner.append(p)?;
        p.extend(self.grant);
        p.extend(self.epoch.to_be_bytes());
        text(p, &self.id)?;
        p.extend(self.position.to_be_bytes());
        p.extend(self.fence.to_be_bytes());
        self.until.validate()?;
        self.until.append(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            grant: digest(r)?,
            epoch: r.u64()?,
            id: string(r)?,
            position: r.u16()?,
            fence: r.u64()?,
            until: InstantValue::read(r)?,
        })
    }
    pub fn same_attempt(&self, other: &Self) -> bool {
        self.grant == other.grant
            && self.fence == other.fence
            && self.epoch == other.epoch
            && self.id == other.id
            && self.position == other.position
            && self.owner == other.owner
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    pub tenant: String,
    pub job: String,
    pub original: Hash,
    pub nonce: [u8; 16],
    pub lease: Lease,
}

impl Request {
    fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.original == [0; 32]
            || self.nonce == [0; 16]
            || execution_selector(&self.lease.owner.execution_id)
                != Some(execution_digest(&self.tenant, &self.job))
        {
            return Err(CodecError::Inconsistent);
        }
        text(p, &self.tenant)?;
        text(p, &self.job)?;
        p.extend(self.original);
        p.extend(self.nonce);
        self.lease.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            tenant: string(r)?,
            job: string(r)?,
            original: digest(r)?,
            nonce: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            lease: Lease::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Intent {
    Start(Box<Admission>),
    GeneratedAppend(Box<append::Build>),
    AppendHold(Box<append::Advance>),
    PrepareAppend(Box<super::planning::Prepare>),
    GeneratedReader(Box<super::reader::Request>),
    NativeIndexReader(Box<super::native_reader::Request>),
    Control(Box<control::Request>),
    Page(Box<Request>),
    Multipart(Box<Request>, Box<multipart::Mutation>),
    Issue(Box<Request>, Box<evidence::Issue>),
    Complete(Box<Request>, Vec<u8>),
    Publish(Box<Request>, Hash, Hash),
}

impl Intent {
    /// A persisted intent can be inspected after an uncertain reply. Only the
    /// initial transition permits a Worker dispatch or a provider operation.
    pub fn enters_provider(&self) -> bool {
        use multipart::Phase::{Aborting, Completing, Initiating, PartIssued};
        match self {
            Self::Issue(..) => true,
            Self::Multipart(_, change) => {
                matches!(change.state.phase, Initiating | PartIssued | Completing | Aborting)
            }
            _ => false,
        }
    }

    pub fn transport_subject(&self) -> (crate::root::directory::RootActorRole, Hash, Option<u64>) {
        let owner = match self {
            Self::NativeIndexReader(v)=>&v.owner,
            Self::GeneratedReader(v)=>&v.owner,
            Self::PrepareAppend(v) => {
                return (
                    crate::root::directory::RootActorRole::Coordinator,
                    v.principal.certificate,
                    Some(v.principal.enrollment),
                )
            }
            Self::AppendHold(v) => {
                return (
                    crate::root::directory::RootActorRole::Coordinator,
                    v.principal.certificate,
                    Some(v.principal.enrollment),
                )
            }
            Self::GeneratedAppend(v) => {
                return (
                    crate::root::directory::RootActorRole::Coordinator,
                    v.principal.certificate,
                    Some(v.principal.enrollment),
                )
            }
            Self::Start(v) => &v.owner,
            Self::Control(v) => &v.owner,
            Self::Page(v)
            | Self::Multipart(v, _)
            | Self::Issue(v, _)
            | Self::Complete(v, _)
            | Self::Publish(v, _, _) => &v.lease.owner,
        };
        (
            crate::root::directory::RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            Some(owner.coordinator_enrollment_revision),
        )
    }
    pub fn digest(&self) -> Result<Hash> {
        let mut p = b"PANGROVA-META-GENERATION-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(sha256(&p))
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Publish(v, manifest, reports) => {
                if *manifest == [0; 32] || *reports == [0; 32] {
                    return Err(CodecError::Bounds);
                }
                p.push(5);
                v.append(p)?;
                p.extend(manifest);
                p.extend(reports);
                Ok(())
            }
            Self::Issue(v, issue) => {
                p.push(3);
                v.append(p)?;
                issue.append(p)
            }
            Self::Complete(v, report) => {
                p.push(4);
                v.append(p)?;
                evidence::report_frame(p, report)
            }
            Self::Control(v) => {
                p.push(6);
                v.append(p)
            }
            Self::Multipart(v, m) => {
                p.push(7);
                v.append(p)?;
                m.append(p)
            }
            Self::NativeIndexReader(v)=>{p.push(if v.text_reader{13}else{12});v.append(p)}
            Self::GeneratedReader(v)=>{p.push(11);v.append(p)}
            Self::PrepareAppend(v) => {
                p.push(10);
                v.append(p)
            }
            Self::AppendHold(v) => {
                p.push(9);
                v.append(p)
            }
            Self::GeneratedAppend(v) => {
                p.push(8);
                v.append(p)
            }
            Self::Start(v) => {
                p.push(1);
                v.append(p)
            }
            Self::Page(v) => {
                p.push(2);
                v.append(p)
            }
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        let v = match r.u8()? {
            13 => Self::NativeIndexReader(Box::new(super::native_reader::Request::read_for(r,true)?)),
            12 => Self::NativeIndexReader(Box::new(super::native_reader::Request::read(r)?)),
            11 => Self::GeneratedReader(Box::new(super::reader::Request::read(r)?)),
            10 => Self::PrepareAppend(Box::new(super::planning::Prepare::read(r)?)),
            9 => Self::AppendHold(Box::new(append::Advance::read(r)?)),
            8 => Self::GeneratedAppend(Box::new(append::Build::read(r)?)),
            6 => Self::Control(Box::new(control::Request::read(r)?)),
            7 => Self::Multipart(
                Box::new(Request::read(r)?),
                Box::new(multipart::Mutation::read(r)?),
            ),
            1 => Self::Start(Box::new(Admission::read(r)?)),
            2 => Self::Page(Box::new(Request::read(r)?)),
            3 => Self::Issue(
                Box::new(Request::read(r)?),
                Box::new(evidence::Issue::read(r)?),
            ),
            5 => Self::Publish(Box::new(Request::read(r)?), digest(r)?, digest(r)?),
            4 => Self::Complete(Box::new(Request::read(r)?), read_frame(r, CHUNK)?),
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

pub fn progress_key(g: u64, tenant: &str, job: &str) -> Result<Vec<u8>> {
    let mut p = prefix(g, 7)?;
    text(&mut p, tenant)?;
    text(&mut p, job)?;
    Ok(p)
}

pub fn lease_key(g: u64, tenant: &str, job: &str, position: u16) -> Result<Vec<u8>> {
    let mut p = prefix(g, 8)?;
    text(&mut p, tenant)?;
    text(&mut p, job)?;
    p.extend(position.to_be_bytes());
    Ok(p)
}

impl Submission {
    /// Only the source stage has no upstream barrier to validate.
    pub fn initial_pages(&self) -> Vec<&Page> {
        if self.execution_kind=="BUILD" && self.artifact_type=="TEXT_INDEX" {
            return crate::source::indexing::native::bm25::Graph::parse(self).map_or_else(Vec::new,|g|g.pages);
        }
        let mut pages = self.pages.iter().collect::<Vec<_>>();
        pages.sort_by_key(|p| (p.stage, p.ordinal));
        if let Some(first) = pages.first() {
            let stage = first.stage;
            pages.retain(|p| p.stage == stage);
        }
        pages
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Grant {
    pub revision: u64,
    pub roles: Vec<String>,
    pub inputs: Vec<Hash>,
}
impl Grant {
    pub fn digest(&self) -> Result<Hash> {
        let mut body = b"PANGROVA-GENERATION-DISPATCH-GRANT-V1\0".to_vec();
        body.extend(self.revision.to_be_bytes());
        body.extend((self.roles.len() as u64).to_be_bytes());
        for role in &self.roles {
            text(&mut body, role)?;
        }
        for input in &self.inputs {
            body.extend(input);
        }
        Ok(sha256(&body))
    }
}

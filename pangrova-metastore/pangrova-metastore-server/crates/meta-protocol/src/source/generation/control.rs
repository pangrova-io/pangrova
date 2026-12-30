// SPDX-License-Identifier: Apache-2.0
//! Fenced scheduling changes. A delay never makes a dispatched page retryable.
use super::*;
use crate::command::InstantValue;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Defer(InstantValue),
    Return {
        position: u16,
        fence: u64,
        epoch: u64,
        after: InstantValue,
    },
    Cancel,
    Fail { position:u16, fence:u64, epoch:u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub owner: DdlExecutionOwner,
    pub tenant: String,
    pub job: String,
    pub original: Hash,
    pub nonce: [u8; 16],
    pub reason: Hash,
    pub action: Action,
}
impl Request {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.reason == [0; 32]
            || self.original == [0; 32]
            || self.nonce == [0; 16]
            || execution_selector(&self.owner.execution_id)
                != Some(execution_digest(&self.tenant, &self.job))
        {
            return Err(CodecError::Inconsistent);
        }
        self.owner.append(p)?;
        text(p, &self.tenant)?;
        text(p, &self.job)?;
        p.extend(self.original);
        p.extend(self.nonce);
        p.extend(self.reason);
        match self.action {
            Action::Cancel => p.push(3),
            Action::Fail{position,fence,epoch} => {
                if usize::from(position)>=MAX_PAGES || fence==0 || epoch==0 {return Err(CodecError::Bounds);}
                p.push(4);p.extend(position.to_be_bytes());p.extend(fence.to_be_bytes());p.extend(epoch.to_be_bytes());
            }
            Action::Defer(after) => {
                p.push(1);
                after.validate()?;
                after.append(p);
            }
            Action::Return {
                position,
                fence,
                epoch,
                after,
            } => {
                if epoch == 0 || fence == 0 || usize::from(position) >= MAX_PAGES {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                p.extend(position.to_be_bytes());
                p.extend(fence.to_be_bytes());
                p.extend(epoch.to_be_bytes());
                after.validate()?;
                after.append(p);
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            tenant: string(r)?,
            job: string(r)?,
            original: digest(r)?,
            nonce: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            reason: digest(r)?,
            action: match r.u8()? {
                1 => Action::Defer(InstantValue::read(r)?),
                2 => Action::Return {
                    position: r.u16()?,
                    fence: r.u64()?,
                    epoch: r.u64()?,
                    after: InstantValue::read(r)?,
                },
                3 => Action::Cancel,
                4 => Action::Fail {position:r.u16()?,fence:r.u64()?,epoch:r.u64()?},
                _ => return Err(CodecError::Kind),
            },
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Failure { pub position:u16, pub fence:u64, pub reported:u16 }
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct State {
    pub failure:Option<Failure>,
    pub at: InstantValue,
    pub after: Option<InstantValue>,
    pub returned: u64,
    pub reason: Hash,
}
impl State {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.failure.as_ref().is_some_and(|f| self.after.is_some() || usize::from(f.position)>=MAX_PAGES
                || f.fence==0 || usize::from(f.reported)>=MAX_PAGES) {return Err(CodecError::Inconsistent);}
        if self.reason == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        self.at.validate()?;
        self.at.append(p);
        p.extend(self.returned.to_be_bytes());
        p.extend(self.reason);
        if let Some(until) = self.after {
            p.push(1);
            until.validate()?;
            until.append(p);
        } else {
            p.push(0);
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            failure:None,
            at: InstantValue::read(r)?,
            returned: r.u64()?,
            reason: digest(r)?,
            after: match r.u8()? {
                0 => None,
                1 => Some(InstantValue::read(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}

pub fn key(g: u64, tenant: &str, job: &str) -> Result<Vec<u8>> {
    let mut p = prefix(g, 11)?;
    text(&mut p, tenant)?;
    text(&mut p, job)?;
    Ok(p)
}

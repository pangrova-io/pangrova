//! Durable stage state and its canonical command bodies. Live placement
//! selection and transition planning are owned by the ingress path.
use super::{
    MAX_PREFIX, OriginalStageIssue, StageWorker,
    codec::{member, read_digest, read_member, read_string, string},
    inventory::{MemberRole, OriginalStageTerminal, VerifiedInitial},
    nonzero,
    observation::{OriginalObserverIssue, OriginalStageRetirement},
};
use crate::{
    command::opaque,
    index::Hash,
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    storage::{CodecError, Cursor},
};

fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}

fn optional<T>(
    p: &mut Vec<u8>,
    v: Option<&T>,
    write: impl Fn(&T, &mut Vec<u8>) -> Result<(), CodecError>,
) -> Result<(), CodecError> {
    match v {
        None => p.push(0),
        Some(v) => {
            p.push(1);
            write(v, p)?;
        }
    }
    Ok(())
}

fn read_optional<T>(
    r: &mut Cursor<'_>,
    read: impl Fn(&mut Cursor<'_>) -> Result<T, CodecError>,
) -> Result<Option<T>, CodecError> {
    if flag(r)? {
        Ok(Some(read(r)?))
    } else {
        Ok(None)
    }
}

fn initial(v: &VerifiedInitial, p: &mut Vec<u8>) -> Result<(), CodecError> {
    for f in [
        &v.original_response_sha256,
        &v.inventory_sha256,
        &v.row_root_sha256,
    ] {
        nonzero(f)?;
        p.extend(f);
    }
    if v.count < 3
        || v.count as usize > MAX_PREFIX
        || v.delta_rows == 0
        || v.delta_rows > 4096
        || v.data_objects != u64::from(v.count) - 2
        || v.data_bytes == 0
        || v.data_bytes > 256 * 1024 * 1024
        || v.metadata_bytes == 0
        || v.metadata_bytes > 8 * 1024 * 1024
    {
        return Err(CodecError::Bounds);
    }
    p.extend(v.delta_rows.to_be_bytes());
    p.extend(v.data_objects.to_be_bytes());
    p.extend(v.data_bytes.to_be_bytes());
    p.extend(v.metadata_bytes.to_be_bytes());
    p.extend(v.count.to_be_bytes());
    Ok(())
}

fn read_initial(r: &mut Cursor<'_>) -> Result<VerifiedInitial, CodecError> {
    let original_response_sha256 = read_digest(r)?;
    let inventory_sha256 = read_digest(r)?;
    let row_root_sha256 = read_digest(r)?;
    let v = VerifiedInitial {
        genesis_shape: None,
        original_response_sha256,
        inventory_sha256,
        row_root_sha256,
        delta_rows: r.u64()?,
        data_objects: r.u64()?,
        data_bytes: r.u64()?,
        metadata_bytes: r.u64()?,
        count: r.u16()?,
    };
    initial(&v, &mut Vec::new())?;
    Ok(v)
}

fn terminal(v: &OriginalStageTerminal, p: &mut Vec<u8>) -> Result<(), CodecError> {
    for f in [
        &v.original_response_sha256,
        &v.original_initial_sha256,
        &v.verified_prefix_sha256,
        &v.terminal_inventory_sha256,
        &v.row_root_sha256,
        &v.member_root_sha256,
        &v.index_sha256,
    ] {
        nonzero(f)?;
        p.extend(f);
    }
    if let Some(parent) = v.parent_pack_sha256 {
        nonzero(&parent)?;
        p.extend(parent);
    }
    if v.index_bytes == 0
        || v.index_bytes > 64 * 1024
        || v.index_bytes >= v.pack.bytes
        || v.pack.role != MemberRole::ExtentPack
        || v.cumulative_rows == 0
        || v.cumulative_rows > (1u64 << 32)
        || v.cumulative_objects == 0
        || v.cumulative_objects > 4096 * 512
        || v.cumulative_bytes == 0
        || v.blob_field_id > i32::MAX as u32
    {
        return Err(CodecError::Bounds);
    }
    for n in [
        v.index_bytes,
        v.cumulative_rows,
        v.cumulative_objects,
        v.cumulative_bytes,
    ] {
        p.extend(n.to_be_bytes());
    }
    p.extend(v.blob_field_id.to_be_bytes());
    member(&v.pack, p)
}

fn read_terminal(r: &mut Cursor<'_>, genesis: bool) -> Result<OriginalStageTerminal, CodecError> {
    let v = OriginalStageTerminal {
        original_response_sha256: read_digest(r)?,
        original_initial_sha256: read_digest(r)?,
        verified_prefix_sha256: read_digest(r)?,
        terminal_inventory_sha256: read_digest(r)?,
        row_root_sha256: read_digest(r)?,
        member_root_sha256: read_digest(r)?,
        index_sha256: read_digest(r)?,
        parent_pack_sha256: (!genesis).then(|| read_digest(r)).transpose()?,
        index_bytes: r.u64()?,
        cumulative_rows: r.u64()?,
        cumulative_objects: r.u64()?,
        cumulative_bytes: r.u64()?,
        blob_field_id: r.u32()?,
        pack: read_member(r)?,
    };
    terminal(&v, &mut Vec::new())?;
    Ok(v)
}

fn retirement(v: &OriginalStageRetirement, p: &mut Vec<u8>) -> Result<(), CodecError> {
    v.producer.append(p)?;
    string(p, &v.invocation_id)?;
    for f in [&v.stage_request_sha256, &v.response_sha256] {
        nonzero(f)?;
        p.extend(f);
    }
    Ok(())
}

fn read_retirement(r: &mut Cursor<'_>) -> Result<OriginalStageRetirement, CodecError> {
    let v = OriginalStageRetirement {
        producer: StageWorker::read(r)?,
        invocation_id: read_string(r)?,
        stage_request_sha256: read_digest(r)?,
        response_sha256: read_digest(r)?,
    };
    retirement(&v, &mut Vec::new())?;
    Ok(v)
}

fn observer(v: &OriginalObserverIssue, p: &mut Vec<u8>) -> Result<(), CodecError> {
    v.observer.append(p)?;
    string(p, &v.invocation_id)?;
    nonzero(&v.request_sha256)?;p.extend(v.request_sha256);
    if let Some(frame)=&v.selection_frame {
        if frame.content_sha256!=v.selection_sha256 {return Err(CodecError::Inconsistent);}
        p.extend([0;32]);
        nonzero(&v.selection_sha256)?;p.extend(v.selection_sha256);
        frame.append(p,400*1024)?;
    } else {nonzero(&v.selection_sha256)?;p.extend(v.selection_sha256);}
    Ok(())
}

fn read_observer(r: &mut Cursor<'_>) -> Result<OriginalObserverIssue, CodecError> {
    let worker=StageWorker::read(r)?; let invocation_id=read_string(r)?; let request_sha256=read_digest(r)?;
    let raw:Hash=r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?;
    let (selection_sha256,selection_frame)=if raw==[0;32] {
        (read_digest(r)?,Some(Box::new(ImmutableObjectRef::read(r,400*1024)?)))
    }else{(raw,None)};
    let v = OriginalObserverIssue {observer:worker, invocation_id,request_sha256,selection_sha256,selection_frame};
    observer(&v, &mut Vec::new())?;
    Ok(v)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceStageState {
    pub fingerprint: Hash,
    pub issue: OriginalStageIssue,
    pub initial: Option<VerifiedInitial>,
    pub terminal: Option<Box<OriginalStageTerminal>>,
    pub retirement: Option<OriginalStageRetirement>,
    pub observer: Option<OriginalObserverIssue>,
    pub observed_seal_sha256: Option<Hash>,
}

impl SourceStageState {
    pub fn phase(&self) -> u8 {
        if self.observed_seal_sha256.is_some() {
            6
        } else if self.observer.is_some() {
            5
        } else if self.retirement.is_some() {
            4
        } else if self.terminal.is_some() {
            3
        } else if self.initial.is_some() {
            2
        } else {
            1
        }
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.fingerprint)?;
        p.extend(self.fingerprint);
        self.issue.append(p)?;
        if self.terminal.is_some() && self.initial.is_none()
            || self.retirement.is_some() && self.terminal.is_none()
            || self.observer.is_some() && self.retirement.is_none()
            || self.observed_seal_sha256.is_some() && self.observer.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        if let (Some(i), Some(t)) = (&self.initial, &self.terminal) {
            if t.original_initial_sha256 != i.original_response_sha256
                || t.row_root_sha256 != i.row_root_sha256
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(r) = &self.retirement {
            if r.producer != self.issue.producer
                || r.invocation_id != self.issue.invocation_id
                || r.stage_request_sha256 != self.issue.request_sha256
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(o) = &self.observer {
            if o.observer.fence.identity == self.issue.producer.fence.identity
                || o.observer.certificate_sha256 == self.issue.producer.certificate_sha256
                || o.invocation_id == self.issue.invocation_id
            {
                return Err(CodecError::Inconsistent);
            }
        }
        match &self.initial {
            None => p.push(0),
            Some(i) => {
                p.push(if i.genesis_shape.is_some() { 2 } else { 1 });
                initial(i, p)?;
                if let Some((id, sha)) = i.genesis_shape {
                    if id > i32::MAX as u32 {
                        return Err(CodecError::Bounds);
                    }
                    nonzero(&sha)?;
                    p.extend(id.to_be_bytes());
                    p.extend(sha);
                }
            }
        }
        if let (Some(i), Some(t)) = (&self.initial, &self.terminal) {
            if i.genesis_shape.is_some() != t.parent_pack_sha256.is_none()
                || i.genesis_shape.is_some_and(|(id, _)| id != t.blob_field_id)
            {
                return Err(CodecError::Inconsistent);
            }
        }
        optional(p, self.terminal.as_deref(), terminal)?;
        optional(p, self.retirement.as_ref(), retirement)?;
        optional(p, self.observer.as_ref(), observer)?;
        optional(p, self.observed_seal_sha256.as_ref(), |h, p| {
            nonzero(h)?;
            p.extend(h);
            Ok(())
        })
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let fingerprint = read_digest(r)?;
        let issue = OriginalStageIssue::read(r)?;
        let initial = match r.u8()? {
            0 => None,
            1 => Some(read_initial(r)?),
            2 => {
                let mut i = read_initial(r)?;
                i.genesis_shape = Some((r.u32()?, read_digest(r)?));
                Some(i)
            }
            _ => return Err(CodecError::NonCanonical),
        };
        let genesis = initial.as_ref().is_some_and(|i| i.genesis_shape.is_some());
        let v = Self {
            fingerprint,
            issue,
            initial,
            terminal: read_optional(r, |r| read_terminal(r, genesis).map(Box::new))?,
            retirement: read_optional(r, read_retirement)?,
            observer: read_optional(r, read_observer)?,
            observed_seal_sha256: read_optional(r, read_digest)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceStageAction {
    Issue(OriginalStageIssue),
    Initial {
        original_response: Vec<u8>,
    },
    Start {
        verifier: Option<Box<StageWorker>>,
        ordinal: u16,
        original_start_sha256: Hash,
    },
    Ack {
        ordinal: u16,
        original_start_sha256: Hash,
        original_response: Vec<u8>,
    },
    Verify {
        ordinal: u16,
        original_start_sha256: Hash,
        original_response: Vec<u8>,
    },
    Finalize {
        original_response: Vec<u8>,
    },
    Retire {
        original_response: Vec<u8>,
    },
    IssueObserver {
        observer: OriginalObserverIssue,
        original_selection: Vec<u8>,
    },
    ObserveCandidate {
        original_response: Vec<u8>,
    },
    FrameReserve {
        stage_issue: OriginalStageIssue,
        target: ImmutableObjectTarget,
    },
    FrameStart,
    FrameAck {
        start_sha256: Hash,
        revision: ImmutableObjectRef,
    },
    FrameVerify {
        start_sha256: Hash,
        frame: crate::source::input::OriginalStageInputFrame,
    },
}

fn blob(p: &mut Vec<u8>, raw: &[u8], max: usize) -> Result<(), CodecError> {
    if raw.is_empty() || raw.len() > max {
        return Err(CodecError::Bounds);
    }
    p.extend(
        u32::try_from(raw.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    p.extend(raw);
    Ok(())
}

fn read_blob(r: &mut Cursor<'_>, max: usize) -> Result<Vec<u8>, CodecError> {
    let n = r.u32()? as usize;
    if n == 0 || n > max {
        return Err(CodecError::Bounds);
    }
    Ok(r.take(n)?.to_vec())
}

impl SourceStageAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::Issue(_) => 1,
            Self::Initial { .. } => 2,
            Self::Start { .. } => 3,
            Self::Ack { .. } => 4,
            Self::Verify { .. } => 5,
            Self::Finalize { .. } => 6,
            Self::Retire { .. } => 7,
            Self::IssueObserver { .. } => 8,
            Self::ObserveCandidate { .. } => 9,
            Self::FrameReserve { .. } => 10,
            Self::FrameStart => 11,
            Self::FrameAck { .. } => 12,
            Self::FrameVerify { .. } => 13,
        }
    }

    pub fn may_enter_io(&self) -> bool {
        matches!(
            self,
            Self::Issue(_) | Self::Start { .. } | Self::IssueObserver { .. } | Self::FrameStart
        )
    }

    pub fn is_frame(&self) -> bool {
        self.tag() >= 10
    }

    pub fn ordinal(&self) -> Option<u16> {
        match self {
            Self::Start { ordinal, .. }
            | Self::Ack { ordinal, .. }
            | Self::Verify { ordinal, .. } => Some(*ordinal),
            _ => None,
        }
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::Issue(v) => v.append(p),
            Self::FrameReserve {
                stage_issue,
                target,
            } => {
                stage_issue.append(p)?;
                target.append(p, crate::source::input::MAX_INPUT_FRAME_BYTES)
            }
            Self::FrameStart => Ok(()),
            Self::FrameAck {
                start_sha256,
                revision,
            } => {
                nonzero(start_sha256)?;
                p.extend(start_sha256);
                revision.append(p, crate::source::input::MAX_INPUT_FRAME_BYTES)
            }
            Self::FrameVerify {
                start_sha256,
                frame,
            } => {
                nonzero(start_sha256)?;
                p.extend(start_sha256);
                frame.append(p)
            }
            Self::Initial { original_response } | Self::Finalize { original_response } => {
                blob(p, original_response, 300 * 1024)
            }
            Self::Retire { original_response } | Self::ObserveCandidate { original_response } => {
                blob(p, original_response, 1024)
            }
            Self::Start {
                ordinal,
                original_start_sha256,
                verifier,
            } => {
                if let Some(v) = verifier {
                    p.extend(u16::MAX.to_be_bytes());
                    v.append(p)?;
                }
                if usize::from(*ordinal) > MAX_PREFIX {
                    return Err(CodecError::Bounds);
                }
                p.extend(ordinal.to_be_bytes());
                nonzero(original_start_sha256)?;
                p.extend(original_start_sha256);
                Ok(())
            }
            Self::Ack {
                ordinal,
                original_start_sha256,
                original_response,
            }
            | Self::Verify {
                ordinal,
                original_start_sha256,
                original_response,
            } => {
                if usize::from(*ordinal) > MAX_PREFIX {
                    return Err(CodecError::Bounds);
                }
                p.extend(ordinal.to_be_bytes());
                nonzero(original_start_sha256)?;
                p.extend(original_start_sha256);
                blob(p, original_response, 4096)
            }
            Self::IssueObserver {
                observer: o,
                original_selection,
            } => {
                observer(o, p)?;
                blob(p, original_selection, 400 * 1024)
            }
        }
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match r.u8()? {
            1 => Self::Issue(OriginalStageIssue::read(r)?),
            2 => Self::Initial {
                original_response: read_blob(r, 300 * 1024)?,
            },
            3 => {
                let (verifier, ordinal) = match r.u16()? {
                    u16::MAX => (Some(Box::new(StageWorker::read(r)?)), r.u16()?),
                    v => (None, v),
                };
                Self::Start {
                    ordinal,
                    verifier,
                    original_start_sha256: read_digest(r)?,
                }
            }
            4 => Self::Ack {
                ordinal: r.u16()?,
                original_start_sha256: read_digest(r)?,
                original_response: read_blob(r, 4096)?,
            },
            5 => Self::Verify {
                ordinal: r.u16()?,
                original_start_sha256: read_digest(r)?,
                original_response: read_blob(r, 4096)?,
            },
            6 => Self::Finalize {
                original_response: read_blob(r, 300 * 1024)?,
            },
            7 => Self::Retire {
                original_response: read_blob(r, 1024)?,
            },
            8 => Self::IssueObserver {
                observer: read_observer(r)?,
                original_selection: read_blob(r, 400 * 1024)?,
            },
            9 => Self::ObserveCandidate {
                original_response: read_blob(r, 1024)?,
            },
            10 => Self::FrameReserve {
                stage_issue: OriginalStageIssue::read(r)?,
                target: ImmutableObjectTarget::read(
                    r,
                    crate::source::input::MAX_INPUT_FRAME_BYTES,
                )?,
            },
            11 => Self::FrameStart,
            12 => Self::FrameAck {
                start_sha256: read_digest(r)?,
                revision: ImmutableObjectRef::read(r, crate::source::input::MAX_INPUT_FRAME_BYTES)?,
            },
            13 => Self::FrameVerify {
                start_sha256: read_digest(r)?,
                frame: crate::source::input::OriginalStageInputFrame::read(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceStageIntent {
    // Same canonical exact original elected write/current owner identity as
    // source preparation; its operation discriminator here is always Allocate,
    // not a second mutable command. The StageAction supplies the stage transition.
    pub write: crate::source::prepare::SourcePrepareIntent,
    pub accepted_actor_certificate_sha256: Hash,
    pub action: SourceStageAction,
}

impl SourceStageIntent {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !matches!(
            self.write.action,
            crate::source::prepare::SourcePrepareAction::Allocate
        ) {
            return Err(CodecError::Inconsistent);
        }
        self.write.append(p)?;
        nonzero(&self.accepted_actor_certificate_sha256)?;
        p.extend(self.accepted_actor_certificate_sha256);
        self.action.append(p)
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            write: crate::source::prepare::SourcePrepareIntent::read(r)?,
            accepted_actor_certificate_sha256: read_digest(r)?,
            action: SourceStageAction::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }

    pub fn require_operation(&self, operation: &[u8]) -> Result<(), CodecError> {
        use sha2::{Digest, Sha256};
        opaque(operation)?;
        self.append(&mut Vec::new())?;
        if let SourceStageAction::Start {
            ordinal,
            original_start_sha256,
            ..
        } = &self.action
        {
            let mut h = Sha256::new();
            h.update(b"PANGROVA-META-ORIGINAL-STAGE-START-V17\0");
            h.update(self.write.fingerprint);
            h.update(ordinal.to_be_bytes());
            h.update(operation);
            let actual: Hash = h.finalize().into();
            if &actual != original_start_sha256 {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}

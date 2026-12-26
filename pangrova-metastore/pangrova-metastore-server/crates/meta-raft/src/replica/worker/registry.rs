//! Actual strongly consistent Worker Registry reads. A fixed-revision List
//! task owns one original RocksDB read pin outside the Apply writer gate;
//! no detached cursor can reopen a newer view. Each page reauthorizes the
//! current Coordinator and exact scope under the one original deadline.
mod list;
mod point;
mod watch;

pub(crate) use list::{next_worker_list, open_worker_list};
pub(crate) use point::read_worker_point;
pub(crate) use watch::read_worker_watch;

use crate::replica::{
    authority::selection::{VerifiedActorContext, VerifiedWorkerSelfContext},
    read::deadline::ReadDeadline,
    read::{ReadFailure, TrustedReadClock},
    worker::view::{
        WorkerListLimits, WorkerPage, WorkerPoint, WorkerReadError, WorkerReadRevision,
        WorkerWatchPage,
    },
    ReadPublication,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    storage::PersistedLogId,
    watch::WatchCursor,
    worker::WorkerFence,
};
use meta_storage::GroupDb;
use std::sync::mpsc;

fn map_read(db: &GroupDb, e: WorkerReadError) -> ReadFailure {
    match e {
        WorkerReadError::InvalidRequest => ReadFailure::PermissionDenied,
        WorkerReadError::StaleRoute | WorkerReadError::ResyncRequired => ReadFailure::StaleRoute,
        WorkerReadError::Expired => ReadFailure::DeadlineExceeded,
        WorkerReadError::Corrupt(_) => {
            db.quarantine();
            ReadFailure::Unavailable
        }
        WorkerReadError::NotApplied
        | WorkerReadError::Capacity
        | WorkerReadError::Unavailable(_) => ReadFailure::Unavailable,
    }
}

// A local page, point or Watch read can involve several samples in one pin.
// Its last sample is the lower bound for the subsequent authorization.
fn now(
    clock: &dyn TrustedReadClock,
    latest: &mut InstantValue,
) -> Result<InstantValue, WorkerReadError> {
    let value = clock.now().map_err(WorkerReadError::Unavailable)?;
    if value < *latest || value.validate_micros().is_err() {
        return Err(WorkerReadError::Unavailable(std::io::Error::other(
            "invalid or regressed Worker read clock",
        )));
    }
    *latest = value;
    Ok(value)
}

/// A process-local cursor seal binds only to this original authenticated
/// actor identity. It cannot itself grant read or mutation authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerReadActorIdentity {
    certificate: [u8; 32],
    root_enrollment_revision: u64,
    root_authority_epoch: u64,
    registry_authority_epoch: u64,
    fence: meta_protocol::coordinator::CoordinatorFence,
}
impl WorkerReadActorIdentity {
    fn from_context(c: &VerifiedActorContext) -> Self {
        Self {
            certificate: c.certificate,
            root_enrollment_revision: c.cut.enrollment_revision,
            root_authority_epoch: c.cut.root.authority_epoch,
            registry_authority_epoch: c.cut.registry.authority_epoch,
            fence: c.fence.clone(),
        }
    }
    pub fn seal_binding(&self) -> Vec<u8> {
        let mut p = b"PANGROVA-META-WORKER-READ-ACTOR-V1\0".to_vec();
        p.extend(self.certificate);
        p.extend(self.root_enrollment_revision.to_be_bytes());
        p.extend(self.root_authority_epoch.to_be_bytes());
        p.extend(self.registry_authority_epoch.to_be_bytes());
        for value in [
            &self.fence.identity.coordinator_id,
            &self.fence.identity.incarnation,
        ] {
            p.extend((value.len() as u16).to_be_bytes());
            p.extend(value.as_bytes())
        }
        p.extend(self.fence.generation.to_be_bytes());
        p.extend(self.fence.token.to_be_bytes());
        p
    }
}
#[derive(Clone, Debug)]
pub struct WorkerPointRequest {
    pub route: MetaScopeRoute,
    pub worker_id: String,
    pub expected: Option<WorkerFence>,
    pub minimum: Option<PersistedLogId>,
}
#[derive(Clone, Debug)]
pub enum WorkerPointAuthorization {
    Coordinator(WorkerReadActorIdentity),
    WorkerSelf(VerifiedWorkerSelfContext),
}
#[derive(Clone, Debug)]
pub struct WorkerAuthorizedPoint {
    pub revision: WorkerReadRevision,
    pub point: WorkerPoint,
    pub authorization: WorkerPointAuthorization,
    pub publication: ReadPublication,
}
#[derive(Clone, Debug)]
pub struct WorkerListRequest {
    pub route: MetaScopeRoute,
    pub minimum: Option<PersistedLogId>,
    pub limits: WorkerListLimits,
}
#[derive(Debug)]
pub struct WorkerRegistryPage {
    pub page: WorkerPage,
    pub completed_watch: Option<WatchCursor>,
    pub publication: ReadPublication,
}
/// Opaque bounded handle to actual pinned original read cursor. Drop closes
/// the only producer, so abandoned sessions release the physical read pin.
pub struct WorkerListSession {
    sender: Option<mpsc::SyncSender<list::WorkerListJob>>,
    before: VerifiedActorContext,
    deadline: ReadDeadline,
    revision: WorkerReadRevision,
    latest: InstantValue,
}
impl WorkerListSession {
    pub fn identity(&self) -> WorkerReadActorIdentity {
        WorkerReadActorIdentity::from_context(&self.before)
    }
    pub fn route(&self) -> &MetaScopeRoute {
        &self.before.cut.target
    }
    pub fn absolute_deadline(&self) -> InstantValue {
        self.deadline.absolute
    }
    pub fn cursor_deadline(&self) -> ReadDeadline {
        self.deadline
    }
}
#[derive(Clone, Debug)]
pub struct WorkerWatchRequest {
    pub route: MetaScopeRoute,
    pub cursor: WatchCursor,
    pub activation_version: u64,
    pub max_events: usize,
    pub max_bytes: usize,
}
#[derive(Debug)]
pub struct WorkerAuthorizedWatch {
    pub revision: WorkerReadRevision,
    pub page: WorkerWatchPage,
    pub actor: WorkerReadActorIdentity,
    pub deadline: ReadDeadline,
    pub publication: ReadPublication,
}

//! Root backup plans are bound to the exact authorized capture and dispatch window.
use super::{err, ioerr, StateMachine};
use crate::state_machine::{
    read::deadline::{ReadDeadline, RecoveryMaintenanceWindow},
    root::recovery::RootCaptureFacts,
    TrustedReadClock,
};
use meta_protocol::snapshot::{SnapshotLimits, SnapshotManifest};
use meta_storage::Family;
use std::{io, sync::Arc};

#[derive(Clone)]
pub struct RootBackupPlan {
    facts: RootCaptureFacts,
    activation_version: u64,
    capture: meta_protocol::receipt::archive::backup::BackupCapture,
    manifest: Vec<u8>,
    sequence: u64,
    release_qualified: bool,
}

impl RootBackupPlan {
    pub(in crate::state_machine) fn new(
        facts: RootCaptureFacts,
        activation_version: u64,
        raw: &[u8],
        sha: [u8; 32],
        limits: SnapshotLimits,
        window: RecoveryMaintenanceWindow,
        deadline: ReadDeadline,
    ) -> io::Result<Self> {
        let deadline = deadline.absolute_deadline();
        window
            .require_current_authorization(facts.expires_at, deadline)
            .map_err(|_| {
                err("original current recovery owner cannot cover complete maintenance operation")
            })?;
        window
            .require_next_authorization(facts.next_floor_authorization_until(), deadline)
            .map_err(|_| {
                err("original new floor grant roster cannot cover next complete maintenance window")
            })?;
        let required = window
            .protection_target(facts.required_horizon, facts.observed_at, deadline)
            .map_err(|_| {
                err("root backup protection horizon outside original bounded operation")
            })?;
        let capture = meta_protocol::receipt::archive::backup::BackupCapture::from_manifest(
            facts.purpose.clone(),
            raw,
            sha,
            required,
            limits,
            &facts.route.cluster_incarnation,
            &facts.route.group_id,
        )
        .map_err(ioerr)?;
        let (sequence, _) = capture
            .preview_target(
                &facts.transfer,
                meta_protocol::receipt::archive::backup::BackupSlotKind::Manifest,
                facts.archive_limits().max_object_bytes,
            )
            .map_err(ioerr)?;
        Ok(Self {
            facts,
            activation_version,
            capture,
            manifest: raw.to_vec(),
            sequence,
            release_qualified: true,
        })
    }
    pub(in crate::state_machine) fn resume(
        facts: RootCaptureFacts,
        activation_version: u64,
        limits: SnapshotLimits,
        release_qualified: bool,
    ) -> io::Result<Self> {
        let a = facts
            .backup
            .attempt
            .as_ref()
            .ok_or_else(|| err("original backup active attempt absent"))?;
        a.capture
            .require_manifest(
                &a.canonical_manifest,
                limits,
                &facts.route.cluster_incarnation,
                &facts.route.group_id,
            )
            .map_err(ioerr)?;
        let capture = a.capture.clone();
        let manifest = a.canonical_manifest.clone();
        let sequence = a.sequence;
        Ok(Self {
            facts,
            activation_version,
            capture,
            manifest,
            sequence,
            release_qualified,
        })
    }
    pub fn active(
        &self,
    ) -> Option<&meta_protocol::receipt::archive::backup::RootBackupAttempt> {
        self.facts.backup.attempt.as_deref()
    }
    pub fn release_qualified(&self) -> bool {
        self.release_qualified
    }
    pub fn needs_claim(&self) -> bool {
        self.active().is_some_and(|a| a.holder != self.owner())
    }
    pub fn slot(
        &self,
        kind: meta_protocol::receipt::archive::backup::BackupSlotKind,
        deadline: ReadDeadline,
    ) -> io::Result<crate::node::BackupSlotClaim> {
        let (sequence, target) = if let Some(a) = self.active() {
            (
                a.sequence,
                match kind {
                    meta_protocol::receipt::archive::backup::BackupSlotKind::Manifest => {
                        a.manifest.target().clone()
                    }
                    meta_protocol::receipt::archive::backup::BackupSlotKind::Content => {
                        a.content.target().clone()
                    }
                },
            )
        } else {
            self.capture
                .preview_target(
                    &self.facts.transfer,
                    kind,
                    self.facts.archive_limits().max_object_bytes,
                )
                .map_err(ioerr)?
        };
        if sequence != self.sequence {
            return Err(err("root backup canonical sequence differs"));
        }
        Ok(crate::node::BackupSlotClaim {
            route: self.facts.route.clone(),
            sequence,
            kind: kind.into(),
            archive_operation_id: None,
            target,
            owner: self.owner(),
            absolute_deadline: deadline.absolute_deadline(),
            required_through: self.capture.required_through,
        })
    }
    pub fn owner(&self) -> meta_protocol::receipt::archive::transfer::ArchiveAuthority {
        meta_protocol::receipt::archive::transfer::ArchiveAuthority {
            actor: self.facts.actor.clone(),
            credential_sha256: self.facts.credential,
            scoped_role_sha256: self.facts.role_sha256,
        }
    }
    pub fn manifest(&self) -> &[u8] {
        &self.manifest
    }
    pub fn capture(&self) -> &meta_protocol::receipt::archive::backup::BackupCapture {
        &self.capture
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn group(&self) -> &meta_protocol::root::directory::GroupDescriptor {
        &self.facts.group
    }
    pub fn expires_at(&self) -> meta_protocol::command::InstantValue {
        self.facts.expires_at
    }
    pub fn require_new_dispatch_deadline(
        &self,
        window: RecoveryMaintenanceWindow,
        deadline: ReadDeadline,
    ) -> io::Result<()> {
        window
            .require_current_authorization(self.facts.expires_at, deadline.absolute_deadline())
            .map_err(|_| {
                err("original current recovery owner cannot cover complete maintenance operation")
            })?;
        window
            .require_next_authorization(
                self.facts.next_floor_authorization_until(),
                deadline.absolute_deadline(),
            )
            .map_err(|_| {
                err("original new floor grant roster cannot cover next complete maintenance window")
            })
    }
    pub fn applied(&self) -> meta_protocol::storage::PersistedLogId {
        self.facts.applied
    }
    pub fn ready_at(&self) -> meta_protocol::storage::PersistedLogId {
        self.facts.ready_at
    }
    pub fn route(&self) -> &meta_protocol::command::MetaScopeRoute {
        &self.facts.route
    }
    pub fn archive_limits(&self) -> meta_protocol::receipt::archive::ArchiveLimits {
        self.facts.archive_limits()
    }
    pub fn verification_limits(&self) -> (usize, usize) {
        self.facts.verification_limits()
    }
    pub(crate) fn command(
        &self,
        action: &meta_protocol::receipt::archive::backup::RootBackupAction,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<meta_protocol::command::TypedCommand> {
        use meta_protocol::receipt::archive::control::{ArchiveAction, ArchiveControlCommand};
        Ok(meta_protocol::command::TypedCommand::ArchiveControl(
            ArchiveControlCommand::new(
                self.facts.route.clone(),
                self.activation_version,
                now,
                self.facts.archive_root_sha256,
                self.facts.policy_sha256,
                &self.owner(),
                &ArchiveAction::RootBackup(action.clone()),
                self.facts.archive_limits(),
            )
            .map_err(ioerr)?,
        ))
    }
}

pub struct RootRecoveryCapture {
    source: meta_storage::SnapshotTransferSource,
    plan: RootBackupPlan,
    buffer: std::io::Cursor<Vec<u8>>,
}

impl RootRecoveryCapture {
    pub fn plan(&self) -> &RootBackupPlan {
        &self.plan
    }
    pub fn expires_at(&self) -> meta_protocol::command::InstantValue {
        self.plan.expires_at()
    }
}

impl io::Read for RootRecoveryCapture {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.buffer.position() == self.buffer.get_ref().len() as u64 {
            let Some((_, chunk)) = self.source.next_chunk()? else {
                return Ok(0);
            };
            self.buffer = std::io::Cursor::new(chunk);
        }
        self.buffer.read(out)
    }
}

impl StateMachine {
    pub(crate) async fn reopen_root_backup_capture(
        &self,
        placement: meta_protocol::state::GroupPlacementIdentity,
        plan: RootBackupPlan,
        clock: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
        chunk: usize,
    ) -> io::Result<Option<RootRecoveryCapture>> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| {
                if !plan.release_qualified() || plan.needs_claim() {
                    return Err(err(
                        "old backup capture no longer qualifies new physical START",
                    ));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let now = clock.now()?;
                deadline
                    .check(now, None)
                    .map_err(|_| err("root backup recovery deadline"))?;
                let current = crate::state_machine::root::recovery::read_root_backup_authority(
                    inner,
                    &view,
                    &selected,
                    &placement,
                    plan.facts.credential,
                    now,
                    owner.limits.membership,
                    plan.capture.applied,
                    Some(plan.sequence),
                )?;
                if current.backup != plan.facts.backup
                    || !current.can_continue_original_capture(
                        plan.active().ok_or_else(|| err("active backup absent"))?,
                    )
                {
                    return Err(err(
                        "exact original active backup changed before local reopen",
                    ));
                }
                // Exact canonical persisted manifest only. Missing on a new
                // leader is an explicit unavailable retained capture, not
                // permission to capture newer FSM bytes for the old target.
                // Corrupt, partial or unverified local bytes remain an error.
                if owner.artifacts.selected_missing(&plan.manifest)? {
                    return Ok(None);
                }
                let physical = owner.artifacts.open_selected(
                    plan.manifest.clone(),
                    owner.limits.max_stream_bytes,
                    |file, raw| {
                        owner
                            .validate_artifact(file, raw, inner.apply_limits)
                            .map(|_| ())
                    },
                )?;
                let source = meta_storage::SnapshotTransferSource::prepare(
                    physical,
                    owner.limits.max_stream_bytes,
                    chunk,
                )?;
                if source.artifact_sha256() != plan.capture.content_sha256
                    || source.artifact_bytes() != plan.capture.content_bytes
                {
                    return Err(err("exact original local capture digest differs"));
                }
                Ok(Some(RootRecoveryCapture {
                    source,
                    plan,
                    buffer: std::io::Cursor::new(Vec::new()),
                }))
            })
            .await
    }
    pub(in crate::state_machine) async fn capture_root_recovery(
        &self,
        placement: meta_protocol::state::GroupPlacementIdentity,
        credential: [u8; 32],
        original: RootCaptureFacts,
        clock: Arc<dyn TrustedReadClock>,
        window: RecoveryMaintenanceWindow,
        deadline: ReadDeadline,
        chunk: usize,
    ) -> io::Result<RootRecoveryCapture> {
        let owner = self.snapshots.clone();
        self.core.run(move|inner|{
            let view=inner.db.read_view().map_err(ioerr)?;let selected=inner.selected(&view)?;
            let now=clock.now()?;
            deadline.check(now,Some(original.observed_at)).map_err(|_|err("root recovery capture deadline or clock regression"))?;
            let facts=crate::state_machine::root::recovery::read_root_capture_authority(inner,&view,&selected,&placement,credential,now,owner.limits.membership)?;
            if facts.applied!=original.applied||!original.same_authority(&facts){
                return Err(err("actual root recovery capture authority or exact applied frontier changed; obtain fresh barrier"))
            }
            // Refuse an insufficient selected owner before physical capture
            // as well as before the durable reservation and provider preflight.
            window.require_current_authorization(facts.expires_at,deadline.absolute_deadline()).map_err(|_|err("original current recovery owner cannot cover complete maintenance operation"))?;
            window.require_next_authorization(facts.next_floor_authorization_until(),deadline.absolute_deadline()).map_err(|_|err("original new floor grant roster cannot cover next complete maintenance window"))?;
            drop(view);
            // Same original physical capture method, same ApplyCore gate.
            // Deliberately never call select_built or any Raft purge.
            let physical=owner.capture(inner)?;
            let completed=clock.now()?;
            deadline.check(completed,Some(facts.observed_at)).map_err(|_|err("root recovery capture completed outside exact authority deadline"))?;
            if completed>=facts.expires_at{return Err(err("root recovery capture authority expired"))}
            let manifest=SnapshotManifest::decode(physical.manifest(),owner.limits).map_err(ioerr)?;
            if manifest.last_applied!=Some(facts.applied){return inner.corrupt("root recovery artifact differs from captured applied frontier")}
            let source=meta_storage::SnapshotTransferSource::prepare(physical,owner.limits.max_stream_bytes,chunk)?;
            let raw=inner.db.read_view().map_err(ioerr)?.read(Family::State,&meta_protocol::state::route_key(selected.generation,meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE).map_err(ioerr)?).map_err(ioerr)?.ok_or_else(||err("original root capture selected route absent"))?;
            let(_,route,activation_version)=meta_protocol::state::decode_route(&raw).map_err(ioerr)?;
            if route!=facts.route{return inner.corrupt("root capture exact activated route differs")}
            let plan=RootBackupPlan::new(facts,activation_version,source.manifest(),source.artifact_sha256(),owner.limits,window,deadline)?;
            Ok(RootRecoveryCapture{source,plan,buffer:std::io::Cursor::new(Vec::new())})
        }).await
    }
}

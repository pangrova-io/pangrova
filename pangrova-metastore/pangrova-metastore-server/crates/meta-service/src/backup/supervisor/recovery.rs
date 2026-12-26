//! Dispatch durable root recovery and resume only the selected attempt.
use super::{
    err, required, wire, wire_log, wire_ref, wire_route, wire_slot, wire_time, BackupSlotKind,
    KnownSlot, ReadDeadline, RootBackupAction, RootBackupPlan, RootBackupRecoveryStatus,
    RootBackupRunResult, RootBackupSupervisor, SealedBackupSource, CHUNK,
};
use meta_protocol::receipt::archive::transfer::{ProviderDispatch, SlotPhase, TransferSlot};
use meta_raft::state_machine::RootRecoveryCapture;
use std::{
    io::{self, Cursor},
    time::Duration,
};

enum ActiveResume {
    Abandon,
    Resume(Option<RootRecoveryCapture>),
}
impl RootBackupSupervisor {
    pub(super) async fn run_owned(
        &self,
        credential: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        // Election observation is only bounded read-only discovery. The actual
        // fresh root status/proposal still verifies leadership and current role.
        while !self.root.is_local_leader().await {
            deadline
                .check(self.clock.now()?, None)
                .map_err(|_| err("actual local root leadership unavailable"))?;
            tokio::time::sleep(
                deadline
                    .remaining_monotonic()
                    .min(Duration::from_millis(50)),
            )
            .await;
        }
        let mut abandoned_sequence = None;
        loop {
            let mut status = self
                .root
                .root_backup_recovery_status(credential, self.clock.clone(), deadline)
                .await?;
            // Only coverage maintenance can change the selected view before
            // dispatch. Claims and each slot transition refresh independently.
            if matches!(
                &status,
                RootBackupRecoveryStatus::Idle | RootBackupRecoveryStatus::Released(_)
            ) {
                self.maintain_archive_coverage(credential, deadline).await?;
                status = self
                    .root
                    .root_backup_recovery_status(credential, self.clock.clone(), deadline)
                    .await?;
            }
            match status {
                RootBackupRecoveryStatus::Idle => {
                    if !self
                        .root
                        .prepare_floor_maintenance(
                            credential,
                            self.clock.clone(),
                            self.window,
                            deadline,
                        )
                        .await?
                    {
                        return Err(err("pending recovery not ready"));
                    }
                    return self.run_capture(credential, deadline).await;
                }
                RootBackupRecoveryStatus::Released(id) => {
                    return if self
                        .root
                        .prepare_floor_maintenance(
                            credential,
                            self.clock.clone(),
                            self.window,
                            deadline,
                        )
                        .await?
                    {
                        self.run_capture(credential, deadline).await
                    } else {
                        Ok(RootBackupRunResult {
                            released_at: id,
                            floor_hydration: self
                                .root
                                .hydrate_current_recovery_floor(deadline)
                                .await,
                        })
                    }
                }
                RootBackupRecoveryStatus::Completed {
                    completed,
                    route,
                    group,
                    ready,
                    expires,
                    floor_authorization,
                    pending,
                    owner,
                } => {
                    let deadline = deadline
                        .shorten_recovery_to(self.clock.now()?, expires)
                        .map_err(|_| err("completed root backup recovery deadline"))?;
                    let original = completed.proof.original_refs().0;
                    let size = u64::try_from(original.size_bytes).map_err(err)?;
                    if size == 0 || size > CHUNK as u64 {
                        return Err(err("completed exact original manifest bound"));
                    }
                    let claim = wire::MetaBackupReadClaim {
                        route: Some(wire_route(route.clone())),
                        canonical_snapshot_manifest_sha256: original.content_sha256.to_vec(),
                        original: Some(wire_ref(original)),
                        absolute_deadline: Some(wire_time(deadline.absolute_deadline())),
                        offset: Some(0),
                        length: Some(size),
                        required_through: Some(wire_time(
                            completed.proof.minimum_retained_through(),
                        )),
                        captured_archive_member: None,
                    };
                    let permit = self.permit(deadline).await?;
                    let manifest = self.read.read_range(claim, deadline).await?.0;
                    drop(permit);
                    completed
                        .proof
                        .require_selected_manifest(&manifest, self.limits)
                        .map_err(err)?;
                    return self
                        .release_completed(
                            completed.completed_at,
                            completed.proof,
                            completed.purpose,
                            &manifest,
                            &group,
                            ready,
                            floor_authorization,
                            pending,
                            owner,
                            deadline,
                        )
                        .await;
                }
                RootBackupRecoveryStatus::Active(mut plan) => {
                    // Retain the original full deadline for any still Reserved slot.
                    let operation_deadline = deadline;
                    let deadline = deadline
                        .shorten_recovery_to(self.clock.now()?, plan.expires_at())
                        .map_err(|_| err("active root backup recovery deadline"))?;
                    if plan.needs_claim() {
                        self.commit(
                            &plan,
                            RootBackupAction::Claim {
                                sequence: plan.sequence(),
                            },
                            deadline,
                        )
                        .await?;
                        plan = self
                            .active_status(credential, plan.sequence(), deadline)
                            .await?;
                    }
                    match self.active_resume(&plan, deadline).await? {
                        ActiveResume::Abandon => {
                            let sequence = plan
                                .active()
                                .ok_or_else(|| err("actual active root backup absent"))?
                                .sequence;
                            if abandoned_sequence == Some(sequence) {
                                return Err(err("new root backup attempt became unresumable after explicit abandon"));
                            }
                            let action = {
                                let a = plan
                                    .active()
                                    .ok_or_else(|| err("actual active root backup absent"))?;
                                RootBackupAction::Abandon {
                                    sequence: a.sequence,
                                    reserved_at: a.reserved_at,
                                    manifest_sha256: a.capture.manifest_sha256,
                                    content_sha256: a.capture.content_sha256,
                                }
                            };
                            // Explicit committed abandon tied to the exact attempt/fence/revision;
                            // it consumes the old sequence without touching any floor, then the
                            // fresh capture below uses a new immutable sequence and object keys.
                            self.commit(&plan, action, deadline).await?;
                            abandoned_sequence = Some(sequence);
                            continue;
                        }
                        ActiveResume::Resume(mut content_capture) => {
                            let manifest = self
                                .resume_slot(
                                    &plan,
                                    BackupSlotKind::Manifest,
                                    operation_deadline,
                                    deadline,
                                    &mut content_capture,
                                )
                                .await?;
                            // Refresh the exact durable attempt after any manifest transition.
                            plan = self
                                .active_status(credential, plan.sequence(), deadline)
                                .await?;
                            let content = self
                                .resume_slot(
                                    &plan,
                                    BackupSlotKind::Content,
                                    operation_deadline,
                                    deadline,
                                    &mut content_capture,
                                )
                                .await?;
                            plan = self
                                .active_status(credential, plan.sequence(), deadline)
                                .await?;
                            if !plan.release_qualified() {
                                return Err(err("known immutable ACK preserved; original capture no longer qualifies release, explicit safe abandon/reseed required"));
                            }
                            return self
                                .finish_and_release(plan, manifest, content, deadline)
                                .await;
                        }
                    }
                }
            }
        }
    }
    async fn active_resume(
        &self,
        plan: &RootBackupPlan,
        deadline: ReadDeadline,
    ) -> io::Result<ActiveResume> {
        if plan.needs_claim() {
            return Err(err(
                "active root backup requires exact holder claim before resume or abandon",
            ));
        }
        let a = plan
            .active()
            .ok_or_else(|| err("actual active root backup absent"))?;
        let settled = |slot: &TransferSlot| {
            matches!(
                slot.phase,
                SlotPhase::Acknowledged(..) | SlotPhase::Verified(..)
            )
        };
        let both_settled = settled(&a.manifest) && settled(&a.content);
        if !plan.release_qualified() {
            if both_settled {
                return Err(err("known immutable ACK preserved; original capture no longer qualifies release, explicit safe abandon/reseed required"));
            }
            return Ok(ActiveResume::Abandon);
        }
        // A durable START whose immutable provider ACK never committed may already
        // have reached provider admission/PUT. Never replay that PUT; abandon the
        // exact unresumable attempt and re-capture under a fresh sequence.
        if matches!(a.manifest.phase, SlotPhase::Started(_))
            || matches!(a.content.phase, SlotPhase::Started(_))
        {
            return Ok(ActiveResume::Abandon);
        }
        if matches!(a.content.phase, SlotPhase::Reserved) {
            // Absent node-local artifact after leader failover is an explicit
            // committed abandon + re-capture decision. Existing corrupt/partial bytes
            // are still validated by open_selected and fail closed.
            let Some(capture) = self
                .root
                .reopen_root_backup_capture(plan.clone(), self.clock.clone(), deadline, CHUNK)
                .await?
            else {
                return Ok(ActiveResume::Abandon);
            };
            return Ok(ActiveResume::Resume(Some(capture)));
        }
        Ok(ActiveResume::Resume(None))
    }
    async fn active_status(
        &self,
        credential: [u8; 32],
        sequence: u64,
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupPlan> {
        match self
            .root
            .root_backup_recovery_status(credential, self.clock.clone(), deadline)
            .await?
        {
            RootBackupRecoveryStatus::Active(plan)
                if plan.sequence() == sequence && !plan.needs_claim() =>
            {
                Ok(plan)
            }
            _ => Err(err(
                "actual active root backup owner changed; no new provider I/O",
            )),
        }
    }
    async fn resume_slot(
        &self,
        plan: &RootBackupPlan,
        kind: BackupSlotKind,
        operation_deadline: ReadDeadline,
        deadline: ReadDeadline,
        content_capture: &mut Option<RootRecoveryCapture>,
    ) -> io::Result<KnownSlot> {
        let a = plan
            .active()
            .ok_or_else(|| err("actual active root backup absent"))?;
        let slot: &TransferSlot = match kind {
            BackupSlotKind::Manifest => &a.manifest,
            BackupSlotKind::Content => &a.content,
        };
        match &slot.phase {
            SlotPhase::Reserved => {
                if !plan.release_qualified() {
                    return Err(err("old capture no longer eligible to START; explicit safe abandon/reseed required"));
                }
                plan.require_new_dispatch_deadline(self.window, operation_deadline)?;
                let deadline = operation_deadline;
                let source = match kind {
                    BackupSlotKind::Manifest => {
                        SealedBackupSource::Manifest(Cursor::new(plan.manifest().to_vec()))
                    }
                    BackupSlotKind::Content => {
                        let capture=content_capture.take().ok_or_else(||err("original local capture was not preselected for exact content START"))?;
                        if capture.plan().sequence() != plan.sequence()
                            || capture.plan().capture() != plan.capture()
                        {
                            return Err(err(
                                "preselected local capture does not match current exact attempt",
                            ));
                        }
                        SealedBackupSource::Capture(capture)
                    }
                };
                self.write_slot(plan, kind, source, deadline).await
            }
            SlotPhase::Started(_) => Err(err(
                "original START has unknown immutable ACK; held, never replay PUT",
            )),
            SlotPhase::Acknowledged(starter, original) => {
                let ProviderDispatch::ProviderAdmitted(admitted) = &slot.dispatch else {
                    return Err(err("durable original ACK lacks exact provider admission"));
                };
                let mut claim = plan.slot(kind, deadline)?;
                claim.owner = starter.clone();
                claim.absolute_deadline = required(slot.started_deadline)?;
                let started = wire::MetaBackupStartedClaim {
                    claim: Some(wire_slot(&claim)),
                    started_at: Some(wire_log(admitted.start_log)),
                };
                self.verify_slot(
                    plan,
                    kind,
                    started,
                    required(slot.acknowledged_at)?,
                    original.clone(),
                    admitted.clone(),
                    deadline,
                )
                .await
            }
            SlotPhase::Verified(_, original, retention) => Ok(KnownSlot {
                original: original.clone(),
                retention: retention.clone(),
            }),
        }
    }
}

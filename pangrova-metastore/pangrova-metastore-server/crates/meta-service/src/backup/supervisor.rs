//! Actual first root recovery backup lifecycle. The only physical writer is
//! the existing admitted Java provider SDK. Every phase uses the same actual
//! root proposal owner, immutable original references, and one operation
//! deadline. A lost PUT response never results in a new START/PUT for that
//! attempt; only an explicit committed abandon may consume its sequence and
//! authorize a fresh capture under a new immutable sequence.
use super::{
    codec::{admission, reference, wire_admission, wire_owner, wire_ref, wire_slot},
    provider::{BackupProviderClient, SealedBackupSource},
};
use crate::{
    codec::{time, wire_log, wire_route, wire_time},
    peer::RootRecoveryPeerClient,
};
use meta_protocol::{
    command::InstantValue,
    group::floor::advance::{FloorAdvanceReleaseProof, GroupRecoveryPending},
    object::ImmutableObjectRef,
    receipt::archive::{
        backup::proof::VerifiedBackupCoverage,
        backup::{BackupPurpose, BackupSlotKind, RootBackupAction},
        control::ArchiveControlOutcome,
        safety::FixedRetentionEvidence,
        transfer::ArchiveAuthority,
        transfer::ProviderAdmission,
    },
    root::genesis::RootGenesisRetentionProof,
    rpc as wire,
    scope::recovery::release::ScopeRecoveryReleaseProof,
    snapshot::SnapshotLimits,
    storage::PersistedLogId,
};
use meta_raft::{
    node::{BackupSlotClaim, RunningGroup},
    replica::{
        LocalRootRecoveryIdentity, ReadDeadline, RecoveryMaintenanceWindow, RootBackupPlan,
        RootBackupRecoveryStatus, RootRecoveryAuthority, TrustedReadClock,
    },
};
use std::{
    io::{self, Cursor, Read},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
const CHUNK: usize = 1024 * 1024;
struct CancelWitness(Arc<AtomicBool>);
impl Drop for CancelWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release)
    }
}
/// Every physical proof reader, including a stream producer that outlives
/// cancellation, owns its permit and observes the original bounded turn.
fn witness_guard(
    permit: Arc<OwnedSemaphorePermit>,
    cancel: Arc<AtomicBool>,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
) -> Arc<dyn Fn() -> io::Result<()> + Send + Sync> {
    Arc::new(move || {
        let _permit = &permit;
        if cancel.load(Ordering::Acquire) {
            return Err(err("archive witness cancelled"));
        }
        deadline
            .check(clock.now()?, None)
            .map_err(|_| err("archive witness deadline"))
    })
}
fn err(s: impl std::fmt::Display) -> io::Error {
    io::Error::other(s.to_string())
}
fn required<T>(v: Option<T>) -> io::Result<T> {
    v.ok_or_else(|| err("incomplete original provider response"))
}
pub struct RootBackupSupervisor {
    root: Arc<RunningGroup>,
    upload: BackupProviderClient,
    read: BackupProviderClient,
    network: Arc<dyn RootRecoveryPeerClient>,
    authority: Arc<dyn RootRecoveryAuthority>,
    local: LocalRootRecoveryIdentity,
    clock: Arc<dyn TrustedReadClock>,
    limits: SnapshotLimits,
    io: Arc<Semaphore>,
    workflow: RootMaintenanceAdmission,
    window: RecoveryMaintenanceWindow,
    ack_timeout: Duration,
    provider_certificate: [u8; 32],
    spool: Arc<super::spool::WitnessSpoolPool>,
}
#[derive(Debug)]
pub struct RootBackupRunResult {
    pub released_at: PersistedLogId,
    pub floor_hydration: io::Result<bool>,
}
struct KnownSlot {
    original: ImmutableObjectRef,
    retention: FixedRetentionEvidence,
}
impl RootBackupSupervisor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        root: Arc<RunningGroup>,
        upload: BackupProviderClient,
        read: BackupProviderClient,
        authority: Arc<dyn RootRecoveryAuthority>,
        local: LocalRootRecoveryIdentity,
        limits: SnapshotLimits,
        ack_timeout: Duration,
        recovery_cap: Duration,
        spool: Arc<super::spool::WitnessSpoolPool>,
    ) -> io::Result<Self> {
        // Administrator and voter use different mTLS identities with the same
        // actual group, selected provider, network factory and trusted clock.
        let resolver = upload.resolver();
        if !Arc::ptr_eq(resolver, read.resolver()) || !Arc::ptr_eq(&resolver.root()?, &root) {
            return Err(err("original provider supervisor owner differs"));
        }
        let network = resolver.network.clone();
        let clock = resolver.clock.clone();
        let provider_certificate = resolver.certificate;
        let io = authority.provider_io_permits();
        if io.is_closed() || ack_timeout.is_zero() || provider_certificate == [0; 32] {
            return Err(err("invalid original backup host admission"));
        }
        let window = RecoveryMaintenanceWindow::new(recovery_cap)
            .map_err(|_| err("invalid configured complete root recovery window"))?;
        Ok(Self {
            root,
            upload,
            read,
            network,
            authority,
            local,
            clock,
            limits,
            io,
            workflow: RootMaintenanceAdmission::default(),
            window,
            ack_timeout,
            provider_certificate,
            spool,
        })
    }
    async fn permit(&self, deadline: ReadDeadline) -> io::Result<OwnedSemaphorePermit> {
        tokio::time::timeout_at(deadline.monotonic_end(), self.io.clone().acquire_owned())
            .await
            .map_err(err)?
            .map_err(err)
    }
    async fn commit(
        &self,
        plan: &RootBackupPlan,
        action: RootBackupAction,
        deadline: ReadDeadline,
    ) -> io::Result<PersistedLogId> {
        let result = self
            .root
            .submit_root_backup_action(plan, action, self.clock.clone(), deadline)
            .await?;
        match result.outcome {
            ArchiveControlOutcome::Updated { .. } => Ok(result.id),
            other => Err(err(format!(
                "original backup action not admitted: {other:?}"
            ))),
        }
    }
    fn ack_deadline(&self) -> io::Result<ReadDeadline> {
        let now = self.clock.now()?;
        let n = u64::from(now.nano) + u64::from(self.ack_timeout.subsec_nanos());
        let seconds = self
            .ack_timeout
            .as_secs()
            .checked_add(n / 1_000_000_000)
            .and_then(|n| i64::try_from(n).ok())
            .ok_or_else(|| err("original ACK deadline overflow"))?;
        let absolute = InstantValue {
            epoch_second: now
                .epoch_second
                .checked_add(seconds)
                .ok_or_else(|| err("original ACK deadline overflow"))?,
            nano: (n % 1_000_000_000) as u32,
        };
        ReadDeadline::start_recovery(now, absolute, self.ack_timeout)
            .map_err(|_| err("original ACK persistence deadline"))
    }
    async fn write_slot(
        &self,
        plan: &RootBackupPlan,
        kind: BackupSlotKind,
        source: SealedBackupSource,
        deadline: ReadDeadline,
    ) -> io::Result<KnownSlot> {
        plan.require_new_dispatch_deadline(self.window, deadline)?;
        let slot = plan.slot(kind, deadline)?;
        let sequence = slot.sequence;
        // Repeat exact read-only bucket qualification for the actual still
        // Reserved slot, including after host restart; never dispatch unknown.
        let expected_applied = plan
            .active()
            .map_or(plan.applied(), |attempt| attempt.capture.applied);
        self.preflight_slot(&slot, expected_applied, deadline)
            .await?;
        // Reserve capacity before committing a single-use START. A queue
        // timeout must leave the slot Reserved and safe to resume.
        let permit = self.permit(deadline).await?;
        let started_at = self
            .commit(
                plan,
                RootBackupAction::Start {
                    sequence,
                    kind,
                    absolute_deadline: slot.absolute_deadline,
                },
                deadline,
            )
            .await?;
        let started = wire::MetaBackupStartedClaim {
            claim: Some(wire_slot(&slot)),
            started_at: Some(wire_log(started_at)),
        };
        let ack = self
            .upload
            .put_once(started.clone(), source, deadline, permit)
            .await?;
        // No role read, provider call, HEAD or retry before durable ACK. A valid
        // exact original response may outlive the old owner. Give *only* ACK
        // preservation its independent local bounded deadline, never new I/O.
        let original = reference(ack.original).map_err(err)?;
        let admitted: ProviderAdmission = admission(ack.admission).map_err(err)?;
        let acknowledged_at = self
            .commit(
                plan,
                RootBackupAction::Acknowledge {
                    sequence,
                    kind,
                    claim: admitted.clone(),
                    original: original.clone(),
                },
                self.ack_deadline()?,
            )
            .await?;
        self.verify_slot(
            plan,
            kind,
            started,
            acknowledged_at,
            original,
            admitted,
            deadline,
        )
        .await
    }
    async fn verify_slot(
        &self,
        plan: &RootBackupPlan,
        kind: BackupSlotKind,
        started: wire::MetaBackupStartedClaim,
        acknowledged_at: PersistedLogId,
        original: ImmutableObjectRef,
        admitted: ProviderAdmission,
        deadline: ReadDeadline,
    ) -> io::Result<KnownSlot> {
        let sequence = plan.sequence();
        let retention = self
            .verify_original(
                started,
                acknowledged_at,
                &original,
                plan.capture().required_through,
                admitted,
                &plan.owner(),
                deadline,
            )
            .await?;
        self.commit(
            plan,
            RootBackupAction::Confirm {
                sequence,
                kind,
                original: original.clone(),
                observed_sha256: original.content_sha256,
                retention: retention.clone(),
            },
            deadline,
        )
        .await?;
        Ok(KnownSlot {
            original,
            retention,
        })
    }
    async fn preflight_slot(
        &self,
        slot: &BackupSlotClaim,
        applied: PersistedLogId,
        deadline: ReadDeadline,
    ) -> io::Result<()> {
        let _permit = self.permit(deadline).await?;
        self.upload
            .preflight(
                wire::MetaBackupPreflightRequest {
                    claim: Some(wire_slot(slot)),
                    expected_applied: Some(wire_log(applied)),
                },
                deadline,
            )
            .await?;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    async fn verify_original(
        &self,
        started: wire::MetaBackupStartedClaim,
        acknowledged_at: PersistedLogId,
        original: &ImmutableObjectRef,
        horizon: InstantValue,
        admitted: ProviderAdmission,
        owner: &ArchiveAuthority,
        deadline: ReadDeadline,
    ) -> io::Result<FixedRetentionEvidence> {
        let verify = wire::MetaBackupVerifyRequest {
            started: Some(started),
            acknowledged_at: Some(wire_log(acknowledged_at)),
            original: Some(wire_ref(original)),
            required_through: Some(wire_time(horizon)),
            admission: Some(wire_admission(admitted)),
            current_owner: Some(wire_owner(owner)),
            absolute_deadline: Some(wire_time(deadline.absolute_deadline())),
        };
        let permit = self.permit(deadline).await?;
        let verified = self.upload.verify_known(verify, deadline).await?;
        drop(permit);
        let observed = time(required(verified.observed_at)?).map_err(err)?;
        let retained = time(required(verified.retained_through)?).map_err(err)?;
        FixedRetentionEvidence::from_provider_observation(
            original,
            observed,
            horizon,
            retained,
            i64::MAX as u64,
        )
        .map_err(err)
    }
    /// One periodic host tick; only the actual elected leader may start or
    /// resume any write. A follower may hydrate its exact already-proven local
    /// floor through the same original authority and physical selector.
    pub async fn maintenance_tick(&self, credential: [u8; 32]) -> io::Result<()> {
        let _owner = self.workflow.enter()?;
        let cap = self.window.cap();
        let now = self.clock.now()?;
        let millis = i64::try_from(cap.as_millis()).map_err(err)?;
        let absolute = meta_protocol::state::plus_millis(now, millis).map_err(err)?;
        let deadline = ReadDeadline::start_recovery(now, absolute, cap)
            .map_err(|_| err("root maintenance deadline"))?;
        if self.root.is_local_leader().await {
            let result = self.run_owned(credential, deadline).await?;
            result.floor_hydration?;
            self.retire_terminal_receipt(credential, deadline).await?;
        } else {
            self.root.hydrate_current_recovery_floor(deadline).await?;
        }
        Ok(())
    }
    /// Explicit durable restart dispatcher. A lost write is never retried.
    /// Already-completed/released evidence is consumed through the same owner.
    pub async fn run(
        &self,
        credential: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        let _owner = self.workflow.enter()?;
        let deadline = self
            .window
            .constrain(deadline, self.clock.now()?)
            .map_err(|_| err("manual root recovery deadline exceeds current configured cap"))?;
        self.run_owned(credential, deadline).await
    }
    async fn run_capture(
        &self,
        admin_credential: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        let capture = self
            .root
            .capture_root_backup(
                admin_credential,
                self.clock.clone(),
                self.window,
                deadline,
                CHUNK,
            )
            .await?;
        let plan = capture.plan().clone();
        plan.require_new_dispatch_deadline(self.window, deadline)?;
        // Preflight both exact deterministic next targets before reservation.
        for kind in [BackupSlotKind::Manifest, BackupSlotKind::Content] {
            let slot = plan.slot(kind, deadline)?;
            self.preflight_slot(&slot, plan.applied(), deadline).await?;
        }
        self.commit(
            &plan,
            RootBackupAction::Begin {
                purpose: plan.capture().purpose.clone(),
                manifest: plan.manifest().to_vec(),
                content_sha256: plan.capture().content_sha256,
                required_through: plan.capture().required_through,
            },
            deadline,
        )
        .await?;
        let manifest = self
            .write_slot(
                &plan,
                BackupSlotKind::Manifest,
                SealedBackupSource::Manifest(Cursor::new(plan.manifest().to_vec())),
                deadline,
            )
            .await?;
        let content = self
            .write_slot(
                &plan,
                BackupSlotKind::Content,
                SealedBackupSource::Capture(capture),
                deadline,
            )
            .await?;
        self.finish_and_release(plan, manifest, content, deadline)
            .await
    }
    async fn finish_and_release(
        &self,
        plan: RootBackupPlan,
        manifest: KnownSlot,
        content: KnownSlot,
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        // Both slots are now actual exact current durable VERIFIED. Read again
        // from the original immutable provider, not captured local bytes, to
        // construct the sole canonical VerifiedBackupCoverage prior to Finish.
        let cancel = Arc::new(AtomicBool::new(false));
        let _guard = CancelWitness(cancel.clone());
        let check = witness_guard(
            Arc::new(self.permit(deadline).await?),
            cancel,
            self.clock.clone(),
            deadline,
        );
        let read = self.read.clone();
        let p = plan.clone();
        let clock = self.clock.clone();
        let limits = self.limits;
        let rt = tokio::runtime::Handle::current();
        let proof = tokio::task::spawn_blocking(move || {
            // A detached blocking task must not initiate another range after its owner exits.
            check()?;
            let horizon = manifest
                .retention
                .retained_through
                .min(content.retention.retained_through);
            let bytes = read_object(&read, &rt, &p, &manifest.original, horizon, deadline)?;
            let original = OriginalReader {
                client: read,
                rt,
                plan: p.clone(),
                object: content.original.clone(),
                position: 0,
                horizon,
                deadline,
            };
            let mut reader = original_ranges(original, check);
            let now = clock.now()?;
            deadline
                .check(now, None)
                .map_err(|_| err("root backup proof deadline"))?;
            let proof = VerifiedBackupCoverage::verify(
                p.manifest(),
                &p.route().cluster_incarnation,
                &p.route().group_id,
                manifest.original,
                manifest.retention,
                &bytes,
                content.original,
                content.retention,
                &mut reader,
                p.capture().required_through,
                now,
                limits,
                p.verification_limits().0,
                p.verification_limits().1,
            )?;
            deadline
                .check(clock.now()?, Some(now))
                .map_err(|_| err("root backup proof deadline"))?;
            Ok::<_, io::Error>(proof)
        })
        .await
        .map_err(err)??;
        let completed = self
            .commit(
                &plan,
                RootBackupAction::Finish {
                    sequence: plan.sequence(),
                    manifest: plan.manifest().to_vec(),
                    proof: proof.clone(),
                },
                deadline,
            )
            .await?;
        // Resolve the exact completed typed purpose under a fresh root ReadIndex,
        // not a historical root release marker (which persists forever).
        let status = self
            .root
            .root_backup_recovery_status(
                plan.owner().credential_sha256,
                self.clock.clone(),
                deadline,
            )
            .await?;
        let RootBackupRecoveryStatus::Completed {
            completed: durable,
            group,
            ready,
            floor_authorization,
            pending,
            owner,
            ..
        } = status
        else {
            return Err(err("current completed backup no longer selected"));
        };
        if durable.completed_at != completed
            || durable.proof != proof
            || durable.purpose != plan.capture().purpose
        {
            return Err(err(
                "completed original backup/purpose differs from actual selected",
            ));
        }
        self.release_completed(
            completed,
            proof,
            durable.purpose,
            plan.manifest(),
            &group,
            ready,
            floor_authorization,
            pending,
            owner,
            deadline,
        )
        .await
    }
    async fn release_completed(
        &self,
        completed: PersistedLogId,
        proof: VerifiedBackupCoverage,
        purpose: BackupPurpose,
        manifest: &[u8],
        group: &meta_protocol::root::directory::GroupDescriptor,
        ready: PersistedLogId,
        floor_authorization: InstantValue,
        pending: Option<GroupRecoveryPending>,
        owner: ArchiveAuthority,
        deadline: ReadDeadline,
    ) -> io::Result<RootBackupRunResult> {
        let original_retained = proof.minimum_retained_through();
        let check_next = |ack_min: InstantValue| -> io::Result<()> {
            let now = self.clock.now()?;
            deadline
                .check(now, None)
                .map_err(|_| err("original floor release deadline"))?;
            let due = self
                .window
                .due_before(now)
                .map_err(|_| err("new floor continuity horizon overflow"))?;
            if floor_authorization <= due || original_retained.min(ack_min) <= due {
                return Err(err("completed backup cannot authorize/protect next complete recovery window; original immutable custody retained"));
            }
            Ok(())
        };
        check_next(original_retained)?;
        let release = match (purpose, pending) {
            (BackupPurpose::InitialRoot, None) => {
                let mut acks = Vec::new();
                for member in group.replica_nodes.iter().filter(|m| m.voter) {
                    let ack = if member.placement == *self.root.placement() {
                        self.root
                            .qualify_local_root_recovery(
                                self.local.clone(),
                                completed,
                                &proof,
                                manifest.to_vec(),
                                self.authority.clone(),
                                self.clock.clone(),
                                deadline,
                            )
                            .await?
                    } else {
                        self.network
                            .recover(
                                member,
                                group.membership_log_id,
                                ready,
                                completed,
                                &proof,
                                manifest,
                                deadline,
                            )
                            .await?
                    };
                    acks.push(ack);
                }
                acks.sort_by_key(|a| a.node_id);
                check_next(
                    acks.iter()
                        .map(|a| a.retained_through)
                        .min()
                        .ok_or_else(|| err("empty actual voter proof"))?,
                )?;
                self.root
                    .declare_root_recovery_retention(
                        RootGenesisRetentionProof {
                            completed_at: completed,
                            backup: proof,
                            acks,
                        },
                        self.clock.clone(),
                        deadline,
                    )
                    .await?
            }
            (
                BackupPurpose::ScopeRecovery(p),
                Some(GroupRecoveryPending::ScopeProvision(pending)),
            ) if p.pending_scope_id == pending.route.scope_id
                && p.pending_created == pending.created =>
            {
                let mut acks = Vec::new();
                for member in group.replica_nodes.iter().filter(|m| m.voter) {
                    let ack = if member.placement == *self.root.placement() {
                        self.root
                            .qualify_local_scope_recovery(
                                self.local.clone(),
                                completed,
                                &proof,
                                manifest.to_vec(),
                                self.authority.clone(),
                                self.clock.clone(),
                                deadline,
                            )
                            .await?
                    } else {
                        self.network
                            .recover_scope(
                                member,
                                group.membership_log_id,
                                completed,
                                &proof,
                                manifest,
                                deadline,
                            )
                            .await?
                    };
                    acks.push(ack);
                }
                acks.sort_by_key(|a| a.node_id);
                check_next(
                    acks.iter()
                        .map(|a| a.retained_through)
                        .min()
                        .ok_or_else(|| err("empty actual voter proof"))?,
                )?;
                self.root
                    .declare_scope_recovery(
                        ScopeRecoveryReleaseProof {
                            pending,
                            completed_at: completed,
                            backup: proof,
                            acks,
                        },
                        self.clock.clone(),
                        deadline,
                    )
                    .await?
            }
            (BackupPurpose::FloorAdvance(p), Some(GroupRecoveryPending::FloorAdvance(pending)))
                if p.created == pending.created && p.prior == pending.prior =>
            {
                let mut acks = Vec::new();
                for member in group.replica_nodes.iter().filter(|m| m.voter) {
                    let ack = if member.placement == *self.root.placement() {
                        self.root
                            .qualify_local_scope_recovery(
                                self.local.clone(),
                                completed,
                                &proof,
                                manifest.to_vec(),
                                self.authority.clone(),
                                self.clock.clone(),
                                deadline,
                            )
                            .await?
                    } else {
                        self.network
                            .recover_scope(
                                member,
                                group.membership_log_id,
                                completed,
                                &proof,
                                manifest,
                                deadline,
                            )
                            .await?
                    };
                    acks.push(ack);
                }
                acks.sort_by_key(|a| a.node_id);
                check_next(
                    acks.iter()
                        .map(|a| a.retained_through)
                        .min()
                        .ok_or_else(|| err("empty actual voter proof"))?,
                )?;
                self.root
                    .declare_floor_advance(
                        FloorAdvanceReleaseProof {
                            pending,
                            completed_at: completed,
                            backup: proof,
                            acks,
                        },
                        owner,
                        self.clock.clone(),
                        deadline,
                    )
                    .await?
            }
            _ => {
                return Err(err(
                    "original completed backup purpose and current selected pending scope differ",
                ))
            }
        };
        let floor_hydration = self.root.hydrate_current_recovery_floor(deadline).await;
        Ok(RootBackupRunResult {
            released_at: release,
            floor_hydration,
        })
    }
}
fn read_claim(
    p: &RootBackupPlan,
    object: &ImmutableObjectRef,
    offset: u64,
    length: u64,
    horizon: InstantValue,
    deadline: ReadDeadline,
) -> wire::MetaBackupReadClaim {
    wire::MetaBackupReadClaim {
        route: Some(wire_route(p.route().clone())),
        canonical_snapshot_manifest_sha256: p.capture().manifest_sha256.to_vec(),
        original: Some(wire_ref(object)),
        absolute_deadline: Some(wire_time(deadline.absolute_deadline())),
        offset: Some(offset),
        length: Some(length),
        required_through: Some(wire_time(horizon)),
        captured_archive_member: None,
    }
}
fn read_object(
    client: &BackupProviderClient,
    rt: &tokio::runtime::Handle,
    p: &RootBackupPlan,
    object: &ImmutableObjectRef,
    horizon: InstantValue,
    deadline: ReadDeadline,
) -> io::Result<Vec<u8>> {
    let size = u64::try_from(object.size_bytes).map_err(err)?;
    if size == 0 || size > CHUNK as u64 {
        return Err(err("original manifest read bound"));
    }
    Ok(rt
        .block_on(client.read_range(read_claim(p, object, 0, size, horizon, deadline), deadline))?
        .0)
}
// Check each physical range, not the header, key and value reads served
// from the same authenticated range by the snapshot decoder.
fn original_ranges(
    original: impl Read,
    check: Arc<dyn Fn() -> io::Result<()> + Send + Sync>,
) -> impl Read {
    io::BufReader::with_capacity(CHUNK, super::spool::checked_proof_reader(original, check))
}

struct OriginalReader {
    client: BackupProviderClient,
    rt: tokio::runtime::Handle,
    plan: RootBackupPlan,
    object: ImmutableObjectRef,
    position: u64,
    horizon: InstantValue,
    deadline: ReadDeadline,
}
impl Read for OriginalReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let size = u64::try_from(self.object.size_bytes).map_err(err)?;
        if self.position > size {
            return Err(err("exact original backup read position"));
        }
        let len = (out.len().min(CHUNK) as u64).min(size - self.position);
        if len == 0 {
            return Ok(0);
        }
        let (data, _, _) = self.rt.block_on(self.client.read_range(
            read_claim(
                &self.plan,
                &self.object,
                self.position,
                len,
                self.horizon,
                self.deadline,
            ),
            self.deadline,
        ))?;
        if data.len() as u64 != len {
            return Err(err("exact original backup range length"));
        }
        out[..data.len()].copy_from_slice(&data);
        self.position += len;
        Ok(data.len())
    }
}

mod coverage;
mod recovery;
mod retirement;
#[cfg(test)]
mod tests;

mod admission;
use admission::RootMaintenanceAdmission;

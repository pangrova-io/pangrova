//! Bounded exact original archive retention coverage on the same root
//! supervisor and provider owner. Current witness reads are not captured
//! snapshot grants; each is independently authorized by the current cursor.
use super::*;
use meta_protocol::{
    index::pages::{PathReadLimits, MAX_PAGE_BYTES},
    index::DEPTH,
    receipt::archive::{
        control::ArchiveAction,
        index::{
            coverage::{
                extension::{
                    CoverageExtensionKind, ExtensionAdmission, ExtensionObservation,
                    ExtensionPhase, ExtensionSlot,
                },
                CoverageBudget, CoveragePageEvidence, OriginalCoverageReader,
            },
            OriginalReadUse, OriginalReadWitness, WitnessProofBuilder, WitnessProofSource,
            WitnessedArchiveReader,
        },
        roster::CapturedArchiveScope,
        transfer::{RecoveryVerifiedEvidence, SlotKind},
    },
    storage::CodecError,
};
use meta_raft::node::CoverageMaintenanceWork;

struct CoverageReader {
    work: CoverageMaintenanceWork,
    client: BackupProviderClient,
    minimum: InstantValue,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    runtime: tokio::runtime::Handle,
    spool: Arc<crate::backup::spool::WitnessSpoolPool>,
    permit: Arc<OwnedSemaphorePermit>,
    cancel: Arc<AtomicBool>,
}
fn denied(_: impl std::fmt::Display) -> CodecError {
    CodecError::Inconsistent
}
impl CoverageReader {
    fn check(&self) -> io::Result<InstantValue> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(err("coverage proof cancelled"));
        }
        let now = self.clock.now()?;
        self.deadline
            .check(now, None)
            .map_err(|_| err("coverage proof deadline"))?;
        Ok(now)
    }
    fn range(
        &self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
        required: InstantValue,
    ) -> Result<(Vec<u8>, InstantValue, InstantValue), CodecError> {
        self.check().map_err(denied)?;
        let progress = self
            .work
            .progress
            .as_ref()
            .ok_or(CodecError::Inconsistent)?;
        let budget = PathReadLimits {
            max_page_reads: DEPTH + 1,
            max_total_bytes: (DEPTH as u64 + 1)
                * self.work.limits.max_object_bytes.min(MAX_PAGE_BYTES as u64),
        };
        progress.require_next_original_read_source(
            &self.work.root,
            &self.work.transfer,
            self.work.applied,
            witness,
            object,
            usage,
            self.work.limits,
            budget,
        )?;
        let (offset, length, use_tag) = match usage {
            OriginalReadUse::Range { offset, length } => (offset, length, 1),
            OriginalReadUse::FixedRetention => (0, 0, 2),
        };
        let selected = wire::MetaCoverageCurrentWitness {
            scope_route: Some(wire_route(self.work.route.clone())),
            expected_progress_sha256: progress.commitment()?.to_vec(),
            current_owner: Some(wire_owner(&self.work.owner)),
            usage: use_tag,
        };
        let input = wire::MetaBackupReadClaim {
            route: Some(wire_route(self.work.root_route.clone())),
            canonical_snapshot_manifest_sha256: Vec::new(),
            original: Some(wire_ref(object)),
            absolute_deadline: Some(wire_time(self.deadline.absolute_deadline())),
            offset: Some(offset),
            length: Some(length),
            required_through: Some(wire_time(required)),
            captured_archive_member: Some(
                wire::meta_backup_read_claim::CapturedArchiveMember::CoverageCurrentWitness(
                    selected,
                ),
            ),
        };
        let out = self
            .runtime
            .block_on(
                self.client
                    .read_current_witness_range(input, witness, self.deadline),
            )
            .map_err(denied)?;
        self.check().map_err(denied)?;
        Ok(out)
    }
}
impl WitnessedArchiveReader for CoverageReader {
    fn new_witness(
        &mut self,
        root: [u8; 32],
        budget: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        if self.work.root.commitment(self.work.limits)? != root {
            return Err(CodecError::Inconsistent);
        }
        let max = OriginalReadWitness::maximum_stream_bytes(PathReadLimits {
            max_page_reads: DEPTH + 1,
            max_total_bytes: (DEPTH as u64 + 1)
                * self.work.limits.max_object_bytes.min(MAX_PAGE_BYTES as u64),
        })?;
        self.spool.new_path(
            &self.work.route.scope_id,
            root,
            budget,
            max,
            witness_guard(
                self.permit.clone(),
                self.cancel.clone(),
                self.clock.clone(),
                self.deadline,
            ),
        )
    }
    fn read_exact(
        &mut self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        if !matches!(usage, OriginalReadUse::Range { .. }) {
            return Err(CodecError::Inconsistent);
        }
        Ok(self.range(object, usage, witness, self.minimum)?.0)
    }
}
impl OriginalCoverageReader for CoverageReader {
    fn fixed_retention_witnessed(
        &mut self,
        object: &ImmutableObjectRef,
        required: InstantValue,
        witness: &dyn WitnessProofSource,
    ) -> Result<FixedRetentionEvidence, CodecError> {
        let (_, observed, until) =
            self.range(object, OriginalReadUse::FixedRetention, witness, required)?;
        FixedRetentionEvidence::from_provider_observation(
            object,
            observed,
            required,
            until,
            self.work.limits.max_object_bytes,
        )
    }
    fn read_known_custody(
        &mut self,
        _: &CapturedArchiveScope,
        _: u64,
        _: SlotKind,
        _: &ImmutableObjectRef,
    ) -> Result<Vec<u8>, CodecError> {
        Err(CodecError::Inconsistent)
    }
    fn fixed_retention_known_custody(
        &mut self,
        _: &CapturedArchiveScope,
        _: u64,
        _: SlotKind,
        _: &ImmutableObjectRef,
        _: InstantValue,
    ) -> Result<FixedRetentionEvidence, CodecError> {
        Err(CodecError::Inconsistent)
    }
}
fn coverage_slot(v: CoverageExtensionKind) -> i32 {
    match v {
        CoverageExtensionKind::Page => 1,
        CoverageExtensionKind::Receipt => 2,
    }
}
fn start_wire(
    work: &CoverageMaintenanceWork,
    slot: &ExtensionSlot,
    kind: CoverageExtensionKind,
    progress: [u8; 32],
    started: PersistedLogId,
    absolute: InstantValue,
) -> io::Result<wire::MetaCoverageExtensionStart> {
    let p = work
        .progress
        .as_ref()
        .ok_or_else(|| err("actual current coverage progress absent"))?;
    Ok(wire::MetaCoverageExtensionStart {
        scope_route: Some(wire_route(work.route.clone())),
        expected_progress_sha256: progress.to_vec(),
        slot: coverage_slot(kind),
        original: Some(wire_ref(&slot.original)),
        original_owner: Some(wire_owner(&p.identity.actor)),
        started_at: Some(wire_log(started)),
        absolute_deadline: Some(wire_time(absolute)),
        prior_observed_at: Some(wire_time(slot.before.observed_at)),
        prior_required_through: Some(wire_time(slot.before.required_through)),
        prior_retained_through: Some(wire_time(slot.before.retained_through)),
        required_through: Some(wire_time(p.identity.required)),
    })
}
fn wire_extension_admission(a: &ExtensionAdmission) -> wire::MetaCoverageExtensionAdmission {
    wire::MetaCoverageExtensionAdmission {
        provider_admission: Some(wire_admission(ProviderAdmission {
            start_log: a.started,
            admitted_log: a.admitted,
            claim_id: a.claim,
            provider: a.provider.clone(),
        })),
        prior_progress_sha256: a.prior_progress_sha256.to_vec(),
        original_absolute_deadline: Some(wire_time(a.deadline)),
    }
}
impl RootBackupSupervisor {
    async fn collect_coverage_page(
        &self,
        work: &CoverageMaintenanceWork,
        deadline: ReadDeadline,
        preflight: bool,
    ) -> io::Result<CoveragePageEvidence> {
        let permit = Arc::new(self.permit(deadline).await?);
        let cancel = Arc::new(AtomicBool::new(false));
        let _cancel = CancelWitness(cancel.clone());
        let work = work.clone();
        let now = self.clock.now()?;
        let minimum = if preflight {
            // Existing positive WORM through the entire bounded read operation.
            // A previous still-live root minimum can shorten this operation, but
            // an expired historical scalar never substitutes for actual readback.
            work.root
                .min_retained_through
                .filter(|v| *v > now)
                .unwrap_or(deadline.absolute_deadline())
                .min(deadline.absolute_deadline())
                .min(work.required)
        } else {
            work.required
        };
        let deadline = if preflight {
            deadline
                .shorten_recovery_to(now, minimum)
                .map_err(|_| err("coverage prior retention deadline"))?
        } else {
            deadline
        };
        let mut reader = CoverageReader {
            work: work.clone(),
            client: self.upload.clone(),
            minimum,
            deadline,
            clock: self.clock.clone(),
            runtime: tokio::runtime::Handle::current(),
            spool: self.spool.clone(),
            permit,
            cancel,
        };
        let budget = CoverageBudget {
            max_pages: DEPTH + 1,
            max_page_bytes: (DEPTH as u64 + 1)
                * work.limits.max_object_bytes.min(MAX_PAGE_BYTES as u64),
            max_retention_calls: 2,
            max_logical_receipt_bytes: work.limits.max_object_bytes,
        };
        let task =
            tokio::task::spawn_blocking(move || -> Result<CoveragePageEvidence, CodecError> {
                let progress = work.progress.as_ref().ok_or(CodecError::Inconsistent)?;
                let clock = reader.clock.clone();
                let mut sample = move || clock.now().map_err(denied);
                let (result, _, _) = if preflight {
                    progress.collect_extension_preflight(
                        &work.root,
                        &work.transfer,
                        work.applied,
                        &mut reader,
                        now,
                        minimum,
                        work.limits,
                        budget,
                        &mut sample,
                    )?
                } else {
                    progress.collect_next(
                        &work.root,
                        &work.transfer,
                        work.applied,
                        &mut reader,
                        now,
                        work.limits,
                        budget,
                        &mut sample,
                    )?
                };
                Ok(result)
            });
        tokio::time::timeout_at(deadline.monotonic_end(), task)
            .await
            .map_err(err)?
            .map_err(err)?
            .map_err(err)
    }
    async fn coverage_commit(
        &self,
        work: &CoverageMaintenanceWork,
        action: ArchiveAction,
        deadline: ReadDeadline,
    ) -> io::Result<PersistedLogId> {
        self.root
            .submit_coverage_maintenance(work, action, deadline, self.clock.clone())
            .await
            .map_err(|v| err(format!("coverage maintenance outcome unavailable: {v:?}")))
    }
    async fn coverage_work(
        &self,
        credential: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<Option<CoverageMaintenanceWork>> {
        self.root
            .coverage_maintenance_work(
                credential,
                self.provider_certificate,
                self.window,
                deadline,
                self.clock.clone(),
            )
            .await
            .map_err(|v| err(format!("current coverage work unavailable: {v:?}")))
    }
    async fn observe_coverage(
        &self,
        work: &CoverageMaintenanceWork,
        slot: &ExtensionSlot,
        kind: CoverageExtensionKind,
        admission: &ExtensionAdmission,
        expected: [u8; 32],
        observation: ExtensionObservation,
        retention: FixedRetentionEvidence,
        deadline: ReadDeadline,
    ) -> io::Result<()> {
        self.coverage_commit(
            work,
            ArchiveAction::ObserveCoverageExtension {
                expected_progress: expected,
                provider: work.provider.clone(),
                kind,
                claim: admission.claim,
                observation,
                evidence: RecoveryVerifiedEvidence {
                    original: slot.original.clone(),
                    observed_sha256: slot.original.content_sha256,
                    retention,
                },
            },
            deadline,
        )
        .await?;
        Ok(())
    }
    /// One actual selected scope window. Current full retained-log admission
    /// checks every proposed control; an unknown START/admission is never
    /// dispatched again. Successive host invocations use the persisted cursor.
    pub(super) async fn maintain_archive_coverage(
        &self,
        credential: [u8; 32],
        outer: ReadDeadline,
    ) -> io::Result<()> {
        loop {
            self.root
                .refresh_coverage_maintenance_authority(
                    credential,
                    self.window,
                    outer,
                    self.clock.clone(),
                )
                .await?;
            // A bounded leaf completed beyond the prior proven floor and the
            // remaining complete traversal no longer fits. The ordinary existing
            // floor supervisor now must genuinely capture/qualify/publish/purge
            // before the next coverage window. No fake progress reset.
            if self.root.needs_coverage_intermediate_floor().await? {
                return Ok(());
            }
            let Some(work) = self.coverage_work(credential, outer).await? else {
                return Ok(());
            };
            let deadline = outer
                .shorten_recovery_to(self.clock.now()?, work.expires)
                .map_err(|_| err("coverage current authority deadline"))?;
            let now = self.clock.now()?;
            let Some(p) = &work.progress else {
                self.coverage_commit(
                    &work,
                    ArchiveAction::BeginCoverage {
                        expected_safety: work.safety_sha256,
                        provider: work.provider.clone(),
                        required: work.required,
                    },
                    deadline,
                )
                .await?;
                continue;
            };
            let progress = p.commitment().map_err(err)?;
            // Unknown admitted original extension can be reconciled read-only by
            // an actually current new owner/provider, but never extended again.
            if let Some(extension) = &p.extension {
                let held = [CoverageExtensionKind::Page, CoverageExtensionKind::Receipt]
                    .into_iter()
                    .find_map(|kind| {
                        let slot = extension.slot(kind);
                        if let ExtensionPhase::Admitted(a) = &slot.phase {
                            Some((kind, slot, a))
                        } else {
                            None
                        }
                    });
                if let Some((kind, slot, a)) = held {
                    let start = start_wire(
                        &work,
                        slot,
                        kind,
                        a.prior_progress_sha256,
                        a.started,
                        a.deadline,
                    )?;
                    let input = wire::MetaCoverageExtensionReconcile {
                        original_start: Some(start),
                        original_admission: Some(wire_extension_admission(a)),
                        expected_current_progress_sha256: progress.to_vec(),
                        current_owner: Some(wire_owner(&work.owner)),
                        absolute_deadline: Some(wire_time(deadline.absolute_deadline())),
                    };
                    let permit = self.permit(deadline).await?;
                    let (_, retention) = self
                        .upload
                        .reconcile_coverage_retention(input, deadline, permit)
                        .await?;
                    self.observe_coverage(
                        &work,
                        slot,
                        kind,
                        a,
                        progress,
                        ExtensionObservation::ReconciledReadOnly,
                        retention,
                        deadline,
                    )
                    .await?;
                    continue;
                }
            }
            if work.expires < outer.absolute_deadline()
                && p.can_cancel_at(now)
                && p.identity.actor == work.owner
                && p.identity.provider == work.provider
            {
                // Preserve known original custody and old proof; only the canonical
                // no-unknown cancellation allows the original role to refresh.
                self.coverage_commit(
                    &work,
                    ArchiveAction::CancelCoverage {
                        expected_progress: progress,
                        provider: work.provider.clone(),
                    },
                    deadline,
                )
                .await?;
                return Ok(());
            }
            if p.identity.actor != work.owner
                || p.identity.provider != work.provider
                || now >= p.identity.required
            {
                if !p.can_cancel_at(now) {
                    return Err(err(
                        "original coverage cursor has unresolved physical extension custody",
                    ));
                }
                self.coverage_commit(
                    &work,
                    ArchiveAction::CancelCoverage {
                        expected_progress: progress,
                        provider: work.provider.clone(),
                    },
                    deadline,
                )
                .await?;
                continue;
            }
            if p.steps == work.root.count {
                self.coverage_commit(
                    &work,
                    ArchiveAction::CompleteCoverage {
                        expected_progress: progress,
                        provider: work.provider.clone(),
                    },
                    deadline,
                )
                .await?;
                continue;
            }
            if let Some(extension) = &p.extension {
                let mut reserved = None;
                let mut started = false;
                for kind in [CoverageExtensionKind::Page, CoverageExtensionKind::Receipt] {
                    match extension.slot(kind).phase {
                        ExtensionPhase::Reserved => {
                            if reserved.is_none() {
                                reserved = Some(kind)
                            }
                        }
                        ExtensionPhase::Started { .. } => started = true,
                        _ => {}
                    }
                }
                if started {
                    if p.can_cancel_at(now) {
                        self.coverage_commit(
                            &work,
                            ArchiveAction::CancelCoverage {
                                expected_progress: progress,
                                provider: work.provider.clone(),
                            },
                            deadline,
                        )
                        .await?;
                        continue;
                    }
                    return Err(err(
                        "original coverage START retained; never redispatch an unknown extension",
                    ));
                }
                if let Some(kind) = reserved {
                    let slot = extension.slot(kind);
                    let edge = deadline
                        .absolute_deadline()
                        .min(slot.before.retained_through)
                        .min(p.identity.required);
                    let single = deadline
                        .shorten_recovery_to(now, edge)
                        .map_err(|_| err("coverage extension START deadline"))?;
                    // A local capacity timeout must not consume a one-shot extension.
                    let permit = self.permit(single).await?;
                    let id = self
                        .coverage_commit(
                            &work,
                            ArchiveAction::StartCoverageExtension {
                                expected_progress: progress,
                                provider: work.provider.clone(),
                                kind,
                                deadline: single.absolute_deadline(),
                            },
                            single,
                        )
                        .await?;
                    let current = self
                        .coverage_work(credential, single)
                        .await?
                        .ok_or_else(|| err("known coverage START no longer selected"))?;
                    let p = current
                        .progress
                        .as_ref()
                        .ok_or_else(|| err("known coverage START progress absent"))?;
                    let slot = p
                        .extension
                        .as_ref()
                        .ok_or_else(|| err("known coverage START slot absent"))?
                        .slot(kind);
                    if current.route != work.route
                        || current.owner != work.owner
                        || current.provider != work.provider
                        || !matches!(slot.phase,ExtensionPhase::Started{at,deadline} if at==id&&deadline==single.absolute_deadline())
                    {
                        return Err(err("known original coverage START changed"));
                    }
                    let start = start_wire(
                        &current,
                        slot,
                        kind,
                        p.commitment().map_err(err)?,
                        id,
                        single.absolute_deadline(),
                    )?;
                    let (ack, retention) = self
                        .upload
                        .extend_coverage_retention_once(start, single, permit)
                        .await?;
                    let a = crate::backup::codec::coverage::coverage_admission(ack.admission)
                        .map_err(err)?;
                    let expected = ack
                        .admitted_progress_sha256
                        .try_into()
                        .map_err(|_| err("exact admitted progress digest"))?;
                    self.observe_coverage(
                        &current,
                        slot,
                        kind,
                        &a,
                        expected,
                        ExtensionObservation::OriginalAckReadback,
                        retention,
                        single,
                    )
                    .await?;
                    continue;
                }
            }
            let evidence = match self.collect_coverage_page(&work, deadline, false).await {
                Ok(e) => e,
                Err(e) => {
                    if p.extension.is_some() {
                        return Err(e);
                    }
                    // Only a fresh positive actual exact-version old COMPLIANCE proof,
                    // never the preceding error, can reserve an extension.
                    let preflight = self.collect_coverage_page(&work, deadline, true).await?;
                    if preflight.page_retention.retained_through >= p.identity.required
                        && preflight.receipt_retention.retained_through >= p.identity.required
                    {
                        return Err(e);
                    }
                    self.coverage_commit(
                        &work,
                        ArchiveAction::PrepareCoverageExtension {
                            expected_progress: progress,
                            provider: work.provider.clone(),
                            evidence: preflight,
                        },
                        deadline,
                    )
                    .await?;
                    continue;
                }
            };
            self.coverage_commit(
                &work,
                ArchiveAction::StepCoverage {
                    expected_progress: progress,
                    provider: work.provider.clone(),
                    evidence,
                },
                deadline,
            )
            .await?;
        }
    }
}

//! Reverse object reads require a bounded, sealed proof before publication.
//! Keep the permit and the original deadline with every asynchronous reader.
use super::*;
use crate::backup::{
    codec::{
        coverage::coverage_witness_claim, read_use, receipt::receipt_admission_claim,
        receipt_index_claim, reference,
    },
    spool::{SealedWitness, MAX_CANONICAL_WITNESS_BYTES},
};
use crate::codec::{route, time};
use meta_protocol::receipt::archive::index::WitnessProofSource;
use meta_raft::node::BackupRangeClaim;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
impl BackupAuthorityService {
    pub(super) async fn captured(
        &self,
        request: Request<tonic::Streaming<wire::MetaBackupCapturedAuthorityFrame>>,
    ) -> Result<Response<wire::MetaBackupCapturedAuthorityObservation>, Status> {
        use wire::{
            meta_backup_authority_request::Operation, meta_backup_captured_authority_frame::Value,
            meta_backup_read_claim::CapturedArchiveMember as M,
        };
        let cert = certificate(&request)?;
        let permit = Arc::new(
            self.admission
                .clone()
                .try_acquire_owned()
                .map_err(|_| Status::resource_exhausted("root provider admission bound"))?,
        );
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = CancelWitness(cancelled.clone());
        let mut stream = request.into_inner();
        let started = tokio::time::Instant::now();
        let initial = self
            .clock
            .now()
            .map_err(|_| status(ReadFailure::Unavailable))?;
        let end = started.checked_add(self.recovery_cap).ok_or_else(invalid)?;
        let header = match required(
            required(
                tokio::time::timeout_at(end, stream.message())
                    .await
                    .map_err(|_| status(ReadFailure::DeadlineExceeded))??,
                "captured initial frame",
            )?
            .value,
            "captured initial value",
        )? {
            Value::Header(h) => h,
            _ => return Err(invalid()),
        };
        let raw = required(header.request, "captured request")?;
        let caller = hash(raw.original_peer_certificate_sha256.clone())?;
        let read = match raw.operation.as_ref() {
            Some(Operation::Read(v)) => v,
            _ => return Err(invalid()),
        };
        let absolute = time(required(
            read.absolute_deadline.clone(),
            "captured operation absolute deadline",
        )?)?;
        let now = self
            .clock
            .now()
            .map_err(|_| status(ReadFailure::Unavailable))?;
        if now < initial {
            return Err(status(ReadFailure::Unavailable));
        }
        let mut deadline = ReadDeadline::start_recovery(
            now,
            absolute,
            end.saturating_duration_since(tokio::time::Instant::now()),
        )
        .map_err(|_| status(ReadFailure::DeadlineExceeded))?;
        let length = required(header.witness_bytes, "exact canonical witness bytes")?;
        let digest = hash(header.witness_sha256)?;
        if matches!(
            &read.captured_archive_member,
            Some(M::ReceiptAdmissionWitness(_))
        ) {
            let intent_length =
                required(header.original_intent_bytes, "exact original intent bytes")?;
            let intent_digest = hash(header.original_intent_sha256)?;
            let claim =
                receipt_admission_claim(read, intent_length, intent_digest, length, digest)?;
            let clock =
                meta_raft::state_machine::OperationClock::new(self.clock.clone(), deadline, now)
                    .map_err(|_| status(ReadFailure::Unavailable))?;
            let pre = self
                .root
                .preflight_receipt_admission_range(
                    claim.clone(),
                    cert,
                    caller,
                    deadline,
                    clock.clone(),
                )
                .await
                .map_err(status)?;
            deadline = deadline
                .shorten_to(
                    clock.now().map_err(|_| status(ReadFailure::Unavailable))?,
                    pre.expires_at,
                )
                .map_err(|_| status(ReadFailure::DeadlineExceeded))?;
            let pool = self.spool.clone();
            let scope = claim.scope_route.scope_id.clone();
            let intent_cap = pre.maximum_intent_bytes;
            let witness_cap = pre.maximum_witness_bytes;
            let spool_permit = permit.clone();
            let (mut intent_spool, mut witness_spool) = tokio::time::timeout_at(
                deadline.monotonic_end(),
                tokio::task::spawn_blocking(move || {
                    let _permit = spool_permit;
                    pool.reserve_admission(&scope, intent_length, length, intent_cap, witness_cap)
                }),
            )
            .await
            .map_err(|_| status(ReadFailure::DeadlineExceeded))?
            .map_err(|_| status(ReadFailure::Unavailable))?
            .map_err(|_| Status::resource_exhausted("cold receipt combined spool quota"))?;
            let mut previous = now;
            let mut intent_offset = 0u64;
            loop {
                let sampled = clock.now().map_err(|_| status(ReadFailure::Unavailable))?;
                deadline
                    .check(sampled, Some(previous))
                    .map_err(|_| status(ReadFailure::DeadlineExceeded))?;
                previous = sampled;
                let Some(frame) =
                    tokio::time::timeout_at(deadline.monotonic_end(), stream.message())
                        .await
                        .map_err(|_| status(ReadFailure::DeadlineExceeded))??
                else {
                    break;
                };
                match required(frame.value, "exact cold original proof frame")? {
                    Value::OriginalIntentChunk(chunk) if intent_offset < intent_length => {
                        let offset = required(chunk.offset, "exact original intent offset")?;
                        if offset != intent_offset {
                            return Err(invalid());
                        }
                        intent_offset = intent_offset
                            .checked_add(chunk.data.len() as u64)
                            .ok_or_else(invalid)?;
                        let spool_permit = permit.clone();
                        intent_spool = tokio::time::timeout_at(
                            deadline.monotonic_end(),
                            tokio::task::spawn_blocking(move || {
                                let _permit = spool_permit;
                                intent_spool.append(offset, &chunk.data)?;
                                Ok::<_, std::io::Error>(intent_spool)
                            }),
                        )
                        .await
                        .map_err(|_| status(ReadFailure::DeadlineExceeded))?
                        .map_err(|_| status(ReadFailure::Unavailable))?
                        .map_err(|_| invalid())?;
                    }
                    Value::Chunk(chunk) if intent_offset == intent_length => {
                        let offset = required(chunk.offset, "exact original path offset")?;
                        let spool_permit = permit.clone();
                        witness_spool = tokio::time::timeout_at(
                            deadline.monotonic_end(),
                            tokio::task::spawn_blocking(move || {
                                let _permit = spool_permit;
                                witness_spool.append(offset, &chunk.data)?;
                                Ok::<_, std::io::Error>(witness_spool)
                            }),
                        )
                        .await
                        .map_err(|_| status(ReadFailure::DeadlineExceeded))?
                        .map_err(|_| status(ReadFailure::Unavailable))?
                        .map_err(|_| invalid())?;
                    }
                    _ => return Err(invalid()),
                }
            }
            let seal = |sealed| -> Arc<dyn WitnessProofSource> {
                Arc::new(AdmittedWitness {
                    sealed,
                    permit: permit.clone(),
                    cancelled: cancelled.clone(),
                    clock: clock.clone(),
                    deadline,
                })
            };
            let intent = seal(intent_spool.finish(intent_digest).map_err(|_| invalid())?);
            let witness = seal(witness_spool.finish(digest).map_err(|_| invalid())?);
            let observed = self
                .root
                .verify_receipt_admission_range(
                    claim,
                    intent,
                    witness,
                    cert,
                    caller,
                    deadline,
                    clock.clone(),
                )
                .await
                .map_err(status)?;
            deadline
                .check(
                    clock.now().map_err(|_| status(ReadFailure::Unavailable))?,
                    Some(previous),
                )
                .map_err(|_| status(ReadFailure::DeadlineExceeded))?;
            if observed.provider != pre.provider || observed.preview_claim_id.is_some() {
                return Err(status(ReadFailure::PermissionDenied));
            }
            let (observation, publication) = wire_observation(raw, observed);
            let response = wire::MetaBackupCapturedAuthorityObservation {
                observation: Some(observation),
                witness_bytes: Some(length),
                witness_sha256: digest.to_vec(),
                original_intent_bytes: Some(intent_length),
                original_intent_sha256: intent_digest.to_vec(),
            };
            publication.check(clock.as_ref()).map_err(status)?;
            return Ok(Response::new(response));
        }
        let clock =
            meta_raft::state_machine::OperationClock::tracking(self.clock.clone(), deadline);
        if header.original_intent_bytes.is_some() || !header.original_intent_sha256.is_empty() {
            return Err(invalid());
        }
        let (witness, expected_provider): (
            Option<Arc<dyn WitnessProofSource>>,
            Option<ProviderIdentity>,
        ) = match &read.captured_archive_member {
            Some(
                M::CapturedWitness(_)
                | M::CoverageCurrentWitness(_)
                | M::ReceiptIndexPathWitness(_),
            ) => {
                if length < 34
                    || length > MAX_CANONICAL_WITNESS_BYTES
                    || length > self.spool.max_per_witness()
                {
                    return Err(invalid());
                }
                // Header preflight uses an explicit distinct authority selection. Both
                // routes share the original bounded sealed witness spool, never a grant.
                let (scope, qualified) = match read.captured_archive_member.as_ref() {
                    Some(M::CapturedWitness(meta)) => {
                        let scope = route(required(
                            meta.scope_route.clone(),
                            "exact captured scope route",
                        )?)?;
                        let offset = required(read.offset, "offset")?;
                        let range = required(read.length, "length")?;
                        let preflight = BackupRangeClaim {
                            route: route(required(read.route.clone(), "root route")?)?,
                            manifest_sha256: hash(read.canonical_snapshot_manifest_sha256.clone())?,
                            original: reference(read.original.clone())?,
                            absolute_deadline: absolute,
                            offset,
                            length: range,
                            required_through: time(required(
                                read.required_through,
                                "retention horizon",
                            )?)?,
                            selection: BackupRangeSelection::CapturedWitnessHeader {
                                scope_route: scope.clone(),
                                witness_length: length,
                                witness_sha256: digest,
                                usage: read_use(meta.usage, offset, range)?,
                            },
                        };
                        let q = self
                            .root
                            .read_captured_witness_preflight(
                                preflight,
                                cert,
                                caller,
                                deadline,
                                clock.clone(),
                            )
                            .await
                            .map_err(status)?;
                        (scope, q)
                    }
                    Some(M::CoverageCurrentWitness(_)) => {
                        let claim = coverage_witness_claim(read, length, digest)?;
                        let scope = claim.scope_route.clone();
                        let q = self
                            .root
                            .read_current_coverage_witness_preflight(
                                claim,
                                cert,
                                caller,
                                deadline,
                                clock.clone(),
                            )
                            .await
                            .map_err(status)?;
                        (scope, q)
                    }
                    Some(M::ReceiptIndexPathWitness(_)) => {
                        let claim = receipt_index_claim(read, length, digest)?;
                        let scope = claim.scope_route.clone();
                        let q = self
                            .root
                            .read_receipt_index_witness_preflight(
                                claim,
                                cert,
                                caller,
                                deadline,
                                clock.clone(),
                            )
                            .await
                            .map_err(status)?;
                        (scope, q)
                    }
                    _ => return Err(invalid()),
                };
                deadline = deadline
                    .shorten_recovery_to(
                        clock.now().map_err(|_| status(ReadFailure::Unavailable))?,
                        qualified.expires_at,
                    )
                    .map_err(|_| status(ReadFailure::DeadlineExceeded))?;
                let pool = self.spool.clone();
                let signed = qualified.maximum_bytes;
                let scope = scope.scope_id;
                let spool_permit = permit.clone();
                let mut spool = tokio::time::timeout_at(
                    deadline.monotonic_end(),
                    tokio::task::spawn_blocking(move || {
                        let _permit = spool_permit;
                        pool.reserve(&scope, length, signed)
                    }),
                )
                .await
                .map_err(|_| status(ReadFailure::DeadlineExceeded))?
                .map_err(|_| status(ReadFailure::Unavailable))?
                .map_err(|_| Status::resource_exhausted("captured witness spool quota"))?;
                let mut previous = now;
                loop {
                    let sampled = clock.now().map_err(|_| status(ReadFailure::Unavailable))?;
                    deadline
                        .check(sampled, Some(previous))
                        .map_err(|_| status(ReadFailure::DeadlineExceeded))?;
                    previous = sampled;
                    let Some(frame) =
                        tokio::time::timeout_at(deadline.monotonic_end(), stream.message())
                            .await
                            .map_err(|_| status(ReadFailure::DeadlineExceeded))??
                    else {
                        break;
                    };
                    let chunk = match required(frame.value, "captured witness frame")? {
                        Value::Chunk(v) => v,
                        _ => return Err(invalid()),
                    };
                    let offset = required(chunk.offset, "exact witness offset")?;
                    let spool_permit = permit.clone();
                    spool = tokio::time::timeout_at(
                        deadline.monotonic_end(),
                        tokio::task::spawn_blocking(move || {
                            let _permit = spool_permit;
                            spool.append(offset, &chunk.data)?;
                            Ok::<_, std::io::Error>(spool)
                        }),
                    )
                    .await
                    .map_err(|_| status(ReadFailure::DeadlineExceeded))?
                    .map_err(|_| status(ReadFailure::Unavailable))?
                    .map_err(|_| invalid())?;
                }
                let sealed = spool.finish(digest).map_err(|_| invalid())?;
                (
                    Some(Arc::new(AdmittedWitness {
                        sealed,
                        permit: permit.clone(),
                        cancelled: cancelled.clone(),
                        clock: clock.clone(),
                        deadline,
                    })),
                    Some(qualified.selected_provider),
                )
            }
            Some(M::CapturedCustody(_)) => {
                if length != 0
                    || digest != <[u8; 32]>::from(Sha256::digest([]))
                    || tokio::time::timeout_at(deadline.monotonic_end(), stream.message())
                        .await
                        .map_err(|_| status(ReadFailure::DeadlineExceeded))??
                        .is_some()
                {
                    return Err(invalid());
                }
                (None, None)
            }
            _ => return Err(invalid()),
        };
        let observed = if matches!(
            &read.captured_archive_member,
            Some(M::CoverageCurrentWitness(_) | M::ReceiptIndexPathWitness(_))
        ) {
            let observed = match &read.captured_archive_member {
                Some(M::CoverageCurrentWitness(_)) => {
                    let claim = coverage_witness_claim(read, length, digest)?;
                    self.root
                        .read_current_coverage_witness(
                            claim,
                            required(witness, "sealed exact current coverage witness")?,
                            cert,
                            caller,
                            deadline,
                            clock.clone(),
                        )
                        .await
                        .map_err(status)?
                }
                Some(M::ReceiptIndexPathWitness(_)) => {
                    let claim = receipt_index_claim(read, length, digest)?;
                    self.root
                        .read_receipt_index_witness(
                            claim,
                            required(witness, "sealed exact current receipt index witness")?,
                            cert,
                            caller,
                            deadline,
                            clock.clone(),
                        )
                        .await
                        .map_err(status)?
                }
                _ => return Err(invalid()),
            };
            if expected_provider.as_ref() != Some(&observed.provider)
                || observed.preview_claim_id.is_some()
            {
                return Err(status(ReadFailure::PermissionDenied));
            }
            observed
        } else {
            let claim = read_claim(raw.clone(), witness)?;
            let observed = self
                .root
                .read_backup_authority(claim, cert, caller, deadline, clock.clone())
                .await
                .map_err(status)?;
            if expected_provider.is_some_and(|p| p != observed.provider) {
                return Err(Status::permission_denied(
                    "original captured provider changed during proof stream",
                ));
            }
            observed
        };
        let (observation, publication) = wire_observation(raw, observed);
        let response = wire::MetaBackupCapturedAuthorityObservation {
            observation: Some(observation),
            witness_bytes: Some(length),
            witness_sha256: digest.to_vec(),
            original_intent_bytes: None,
            original_intent_sha256: Vec::new(),
        };
        publication.check(clock.as_ref()).map_err(status)?;
        Ok(Response::new(response))
    }
}
/// A canceled request cannot return its real parser/stream permit while a
/// blocking incremental verifier still owns the exact source or reader.
struct CancelWitness(Arc<AtomicBool>);
impl Drop for CancelWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}
struct AdmittedWitness {
    sealed: Arc<SealedWitness>,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    cancelled: Arc<AtomicBool>,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
}
impl WitnessProofSource for AdmittedWitness {
    fn len(&self) -> u64 {
        self.sealed.len()
    }
    fn sha256(&self) -> [u8; 32] {
        self.sealed.sha256()
    }
    fn open_reader(
        &self,
    ) -> Result<Box<dyn std::io::Read + Send>, meta_protocol::storage_model::CodecError> {
        Ok(Box::new(AdmittedWitnessReader {
            reader: self.sealed.reader(),
            _permit: self.permit.clone(),
            cancelled: self.cancelled.clone(),
            clock: self.clock.clone(),
            deadline: self.deadline,
            previous: None,
        }))
    }
}
struct AdmittedWitnessReader {
    reader: Box<dyn std::io::Read + Send>,
    _permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    cancelled: Arc<AtomicBool>,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
    previous: Option<InstantValue>,
}
impl AdmittedWitnessReader {
    fn check(&mut self) -> std::io::Result<()> {
        let now = self.clock.now()?;
        if self.cancelled.load(Ordering::Acquire)
            || self.deadline.check(now, self.previous).is_err()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "captured witness verification canceled or expired",
            ));
        }
        self.previous = Some(now);
        Ok(())
    }
}
impl std::io::Read for AdmittedWitnessReader {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        self.check()?;
        let n = self.reader.read(bytes)?;
        self.check()?;
        Ok(n)
    }
}

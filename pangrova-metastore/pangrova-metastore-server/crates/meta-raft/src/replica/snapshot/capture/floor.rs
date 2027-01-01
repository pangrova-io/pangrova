//! External recovery-floor snapshot hydration artifacts and provider I/O.
use super::super::{err, ioerr, SnapshotGrantIdentity, SnapshotOwner};
use crate::{
    recovery_floor::GroupRecoveryRuntime,
    replica::{
        read::deadline::ReadDeadline,
        root::recovery::{RootCaptureFacts, RootRecoveryArchiveSession},
    },
};
use meta_protocol::{
    receipt::archive::backup::proof::VerifiedBackupCoverage, storage::max_encoded_envelope_bytes,
};
use meta_state_machine::ApplyLimits;
use meta_storage::SnapshotData as PhysicalSnapshot;
use std::{io, sync::Arc};

pub(super) struct FloorArtifact {
    pub(super) facts: RootCaptureFacts,
    pub(super) grants: Vec<SnapshotGrantIdentity>,
    pub(super) session: Option<std::sync::Mutex<Box<dyn RootRecoveryArchiveSession>>>,
    pub(super) deadline: ReadDeadline,
    pub(super) last_observed: meta_protocol::command::InstantValue,
}

pub(super) struct CapturedSnapshot {
    pub(super) data: PhysicalSnapshot,
    pub(super) floor: Option<FloorArtifact>,
    pub(super) already_selected: bool,
}

pub(super) enum CapturePlan {
    Floor {
        context: GroupRecoveryRuntime,
        facts: RootCaptureFacts,
        apply: ApplyLimits,
    },
    Held,
}

pub(crate) struct FloorHydrationPlan {
    pub(super) owner: Arc<SnapshotOwner>,
    pub(super) context: GroupRecoveryRuntime,
    pub(super) facts: RootCaptureFacts,
    pub(super) apply: ApplyLimits,
    pub(super) deadline: ReadDeadline,
}

pub(crate) struct PreparedFloorArtifact {
    pub(super) owner: Arc<SnapshotOwner>,
    pub(super) capture: CapturedSnapshot,
}

impl FloorHydrationPlan {
    pub(crate) async fn execute(self) -> io::Result<PreparedFloorArtifact> {
        let Self {
            owner,
            context,
            facts,
            apply,
            deadline,
        } = self;
        let permit = tokio::time::timeout_at(
            deadline.end,
            context.authority.provider_io_permits().acquire_owned(),
        )
        .await
        .map_err(ioerr)?
        .map_err(ioerr)?;
        tokio::time::timeout_at(
            deadline.end,
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let mut capture = owner.hydrate_floor(context, facts, apply, deadline)?;
                let floor = capture
                    .floor
                    .as_mut()
                    .ok_or_else(|| err("actual floor hydration proof missing"))?;
                let mut session = floor
                    .session
                    .take()
                    .ok_or_else(|| err("floor provider session already consumed"))?
                    .into_inner()
                    .map_err(|_| err("floor provider session poisoned"))?;
                if session.local_grants()? != floor.grants {
                    return Err(err("floor current provider role changed before selection"));
                }
                let now = session.current_clock()?;
                if now.nano % 1000 != 0
                    || now >= floor.facts.expires_at
                    || floor
                        .deadline
                        .check(now, Some(floor.last_observed))
                        .is_err()
                {
                    return Err(err("floor provider authority expired before selection"));
                }
                floor.last_observed = now;
                drop(session);
                Ok(PreparedFloorArtifact { owner, capture })
            }),
        )
        .await
        .map_err(ioerr)?
        .map_err(ioerr)?
    }
}

impl SnapshotOwner {
    // Actual current floor provider I/O, outside the serialized apply gate.
    // Reuse an already sealed local exact artifact only after full immutable
    // digest/length/canonical verification. Absent file alone allows one
    // authorized original provider hydration; corrupt file is not overwritten.
    fn hydrate_floor(
        &self,
        context: GroupRecoveryRuntime,
        facts: RootCaptureFacts,
        apply: ApplyLimits,
        deadline: ReadDeadline,
    ) -> io::Result<CapturedSnapshot> {
        use std::io::{Read, Seek, SeekFrom, Write};
        let floor = facts
            .floor
            .as_ref()
            .ok_or_else(|| err("actual recovery floor absent"))?;
        let now = context.clock.now()?;
        let deadline = deadline
            .shorten_recovery_to(now, facts.expires_at)
            .map_err(|_| err("actual floor recovery deadline"))?;
        let grants = facts.local_grant_identities(&context.placement)?;
        let mut session = context.authority.open_floor_recovery(
            &context.placement,
            &context.local,
            floor,
            deadline,
        )?;
        if session.local_grants()? != grants {
            return Err(err("current floor provider session local grant differs"));
        }
        let (manifest_ref, content_ref) = floor.backup.original_refs();
        let manifest_bound = u64::try_from(
            max_encoded_envelope_bytes(self.limits.max_manifest_bytes).map_err(ioerr)?,
        )
        .map_err(ioerr)?;
        manifest_ref.validate(manifest_bound).map_err(ioerr)?;
        content_ref
            .validate(self.limits.max_stream_bytes)
            .map_err(ioerr)?;
        let manifest = session.read_backup_manifest(manifest_ref).map_err(ioerr)?;
        floor
            .backup
            .require_selected_manifest(&manifest, self.limits)
            .map_err(ioerr)?;
        let required = floor.minimum_retained_through();
        if required < facts.required_horizon {
            return Err(err("original floor retention below current policy"));
        }
        let m_retention = session
            .fixed_retention_backup(manifest_ref, required)
            .map_err(ioerr)?;
        let c_retention = session
            .fixed_retention_backup(content_ref, required)
            .map_err(ioerr)?;
        let observed = context.clock.now()?;
        deadline
            .check(observed, Some(now))
            .map_err(|_| err("floor provider retention observation deadline"))?;
        if m_retention.observed_at < now || c_retention.observed_at < now {
            return Err(err(
                "floor provider retention observation stale before current session",
            ));
        }
        let archive = facts.archive_limits();
        let verify = |file: &mut std::fs::File, raw: &[u8]| -> io::Result<()> {
            if raw != manifest.as_slice() {
                return Err(err("local immutable floor manifest differs"));
            }
            file.seek(SeekFrom::Start(0))?;
            self.validate_artifact(&mut *file, raw, apply)?;
            file.seek(SeekFrom::Start(0))?;
            let proof = VerifiedBackupCoverage::verify(
                raw,
                &self.cluster,
                &self.group,
                manifest_ref.clone(),
                m_retention.clone(),
                raw,
                content_ref.clone(),
                c_retention.clone(),
                &mut *file,
                required,
                observed,
                self.limits,
                archive.max_receipt_payload,
                archive.max_roster_anchors,
            )?;
            if proof.applied() != floor.floor()
                || proof.original_refs() != floor.backup.original_refs()
                || proof.minimum_retained_through() < floor.minimum_retained_through()
            {
                return Err(err("rehydrated original floor proof differs"));
            }
            Ok(())
        };
        let data = match self.artifacts.open_selected(
            manifest.clone(),
            self.limits.max_stream_bytes,
            verify,
        ) {
            Ok(data) => data,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let bytes = u64::try_from(content_ref.size_bytes).map_err(ioerr)?;
                let cap = bytes
                    .checked_add(1)
                    .ok_or_else(|| err("floor exact content read bound overflow"))?;
                let mut reader = session.open_exact_backup(content_ref, cap, deadline)?;
                let mut stage = self.artifacts.new_stage(bytes)?;
                let mut remaining = bytes;
                let mut buf = [0u8; 65536];
                while remaining > 0 {
                    deadline
                        .check(context.clock.now()?, Some(observed))
                        .map_err(|_| err("floor content recovery deadline"))?;
                    let n = remaining.min(buf.len() as u64) as usize;
                    reader.read_exact(&mut buf[..n])?;
                    stage.writer().write_all(&buf[..n])?;
                    remaining -= n as u64;
                }
                if reader.read(&mut buf[..1])? != 0 {
                    return Err(err("floor original exact content has trailing bytes"));
                }
                self.artifacts.seal(
                    stage,
                    manifest.clone(),
                    self.limits.max_stream_bytes,
                    verify,
                )?
            }
            Err(e) => return Err(e),
        };
        if session.local_grants()? != grants {
            return Err(err("floor provider grant changed during exact recovery"));
        }
        let completed = context.clock.now()?;
        let provider_now = session.current_clock()?;
        if completed >= facts.expires_at
            || provider_now.nano % 1000 != 0
            || provider_now < observed
            || deadline.check(completed, Some(observed)).is_err()
            || deadline.check(provider_now, Some(observed)).is_err()
        {
            return Err(err("floor actual provider recovery no longer live"));
        }
        Ok(CapturedSnapshot {
            data,
            floor: Some(FloorArtifact {
                facts,
                grants,
                session: Some(std::sync::Mutex::new(session)),
                deadline,
                last_observed: completed.max(provider_now),
            }),
            already_selected: false,
        })
    }
}

//! One proposal gate accounts for queue time, retained capacity and append uncertainty.
use super::{err, MetaConfig, RunningGroup};
use meta_protocol::command::InstantValue;
use std::{io, sync::Arc};

#[cfg(test)]
tokio::task_local! {
    pub(crate) static PROPOSAL_GATE_WAIT: Arc<tokio::sync::Notify>;
}
impl RunningGroup {
    /// Actual single root leader proposal owner. No caller can select a
    /// reserved admission flag: only exact internal typed bootstrap
    /// commands qualify here. Future real recovery role/grant proposals
    /// must use this same port with their independently verified scope.
    pub(crate) async fn submit_root_command(
        &self,
        command: meta_protocol::command::TypedCommand,
    ) -> io::Result<meta_protocol::command::TypedResponse> {
        self.submit_root_inner(command, None)
            .await
            .map(|(_, reply)| reply)
    }
    pub(crate) async fn submit_root_control_command(
        &self,
        command: meta_protocol::command::TypedCommand,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<meta_protocol::command::TypedResponse, crate::replica::ReadFailure> {
        self.submit_root_control_with_id(command, deadline, clock)
            .await
            .map(|(_, reply)| reply)
    }
    pub(crate) async fn submit_root_control_with_id(
        &self,
        command: meta_protocol::command::TypedCommand,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<
        (
            meta_protocol::storage::PersistedLogId,
            meta_protocol::command::TypedResponse,
        ),
        crate::replica::ReadFailure,
    > {
        self.submit_root_inner(command, Some((deadline, clock)))
            .await
            .map_err(|e| {
                if e.kind() == io::ErrorKind::TimedOut {
                    crate::replica::ReadFailure::DeadlineExceeded
                } else if e.kind() == io::ErrorKind::InvalidInput {
                    crate::replica::ReadFailure::PermissionDenied
                } else {
                    crate::replica::ReadFailure::Unavailable
                }
            })
    }
    // Same actual owner/gate for bootstrap, root admin and original provider
    // admission. Internal typed callers cannot choose reserved capacity.
    async fn submit_root_inner(
        &self,
        mut command: meta_protocol::command::TypedCommand,
        deadline: Option<(
            crate::replica::ReadDeadline,
            Arc<dyn crate::replica::TrustedReadClock>,
        )>,
    ) -> io::Result<(
        meta_protocol::storage::PersistedLogId,
        meta_protocol::command::TypedResponse,
    )> {
        use meta_protocol::{
            command::TypedCommand,
            root::actor::RootActorChange,
            root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
        };
        // These commands use the host sample for business expiry
        // independently of the signed intent and immutable archive proof.
        fn dispatch_time(command: &mut TypedCommand) -> Option<&mut InstantValue> {
            use meta_protocol::source::publication::SourceIntent;
            match command {
                TypedCommand::ExecutionOwner(c) => Some(&mut c.observed_at),
                TypedCommand::TaskWindow(c) => Some(&mut c.observed_at),
                TypedCommand::QueryJournal(c) => Some(&mut c.observed_at),
                TypedCommand::SourceAuthority(c)
                    if matches!(
                        c.intent,
                        SourceIntent::AttestSubject(_)
                            | SourceIntent::Accept(_)
                            | SourceIntent::Prepare(_)
                            | SourceIntent::Stage(_)
                            | SourceIntent::Task(_)
                            | SourceIntent::TaskFrame(_)
                            | SourceIntent::RevokeInsertRestrict(_)
                            | SourceIntent::ManagedIcebergCatalog(_)
                            | SourceIntent::FileSpace(_)
                            | SourceIntent::StorageProfile(_)
                    ) =>
                {
                    Some(&mut c.observed_at)
                }
                _ => None,
            }
        }
        meta_state_machine::validate_command(&command)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let mut latest = dispatch_time(&mut command).copied();
        fn require_deadline(
            timing: &Option<(
                crate::replica::ReadDeadline,
                Arc<dyn crate::replica::TrustedReadClock>,
            )>,
            latest: &mut Option<InstantValue>,
        ) -> io::Result<()> {
            if let Some((deadline, clock)) = timing {
                let now = clock.now()?;
                if now.nano % 1000 != 0 {
                    return Err(err("trusted root control time is not canonical"));
                }
                deadline
                    .check(now, *latest)
                    .map_err(|failure| match failure {
                        crate::replica::DeadlineFailure::Exceeded => io::Error::new(
                            io::ErrorKind::TimedOut,
                            "root control deadline before submission",
                        ),
                        crate::replica::DeadlineFailure::ClockRegressed => {
                            err("trusted root control clock regressed")
                        }
                    })?;
                if latest.is_some() {
                    *latest = Some(now);
                }
            }
            Ok(())
        }
        require_deadline(&deadline, &mut latest)?;
        let lock = self.proposal_gate.clone().lock_owned();
        #[cfg(test)]
        let _ = PROPOSAL_GATE_WAIT.try_with(|ready| ready.notify_one());
        let gate = match &deadline {
            Some((d, _)) => tokio::time::timeout_at(d.end, lock).await.map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "root proposal gate deadline")
            })?,
            None => lock.await,
        };
        require_deadline(&deadline, &mut latest)?;
        let reserved = match &command {
            TypedCommand::RootGenesis(_)
            | TypedCommand::RootGenesisReady(_)
            | TypedCommand::RootGenesisRetention(_)
            | TypedCommand::RootGroup(
                meta_protocol::group::provision::RootGroupCommand::TargetBootstrap { .. },
            ) => true,
            TypedCommand::RootRecoveryAnchor(c) => c.route.scope_id == ROOT_DIRECTORY_SCOPE,
            TypedCommand::RootEmergency(c) => {
                c.intent().map_err(err)?.route.scope_id == ROOT_DIRECTORY_SCOPE
            }
            TypedCommand::RootActor(c) if c.route.scope_id == ROOT_DIRECTORY_SCOPE => {
                match &c.intent.change {
                    RootActorChange::Enroll(enrollment) => {
                        enrollment.role == RootActorRole::BackupProvider
                    }
                    RootActorChange::Revoke {
                        certificate,
                        expected_revision,
                    } => {
                        self.state
                            .qualified_backup_provider_for_revoke(
                                self.receiver.db_for_startup(),
                                *certificate,
                                *expected_revision,
                            )
                            .await?
                    }
                }
            }
            TypedCommand::SnapshotArchiveAdminRole(c) => {
                c.details().map_err(err)?.0.route.scope_id == ROOT_DIRECTORY_SCOPE
            }
            TypedCommand::SnapshotInstallGrant(c) => {
                c.details().map_err(err)?.0.route.scope_id == ROOT_DIRECTORY_SCOPE
            }
            TypedCommand::ArchiveControl(c) => c
                .is_root_backup_control(self.limits.entry.max_command_bytes)
                .map_err(err)?,
            _ => false,
        };
        let ordinary = meta_state_machine::recovery::requires_live_ordinary_floor(
            &command,
            self.limits.entry.max_command_bytes,
        )
        .map_err(err)?;
        let state = self.state.clone();
        let expected = self.receiver.db_for_startup();
        let reader = self.log_read.clone();
        let raft = self.raft.clone();
        let maximum_command = self.limits.entry.max_command_bytes;
        let max = self.limits.entry.max_encoded_entry_bytes().map_err(err)?;
        let until = deadline.as_ref().map(|(d, _)| d.end);
        // A canceled RPC cannot drop the reservation once actual submission
        // is in flight. A lost/late reply remains unknown, never permission.
        let task = tokio::spawn(async move {
            let _gate = gate;
            reader.require_no_unresolved_root_control(&command).await?;
            let receipt_work = match &command {
                TypedCommand::ArchiveControl(c) => {
                    c.is_receipt_work_control(maximum_command).map_err(err)?
                }
                _ => false,
            };
            let receipt_credit = if receipt_work {
                let Some((timing, _)) = &deadline else {
                    return Err(err(
                        "receipt capacity preview requires bounded actual deadline",
                    ));
                };
                state
                    .receipt_capacity_credit(expected.clone(), command.clone(), *timing)
                    .await?
            } else {
                None
            };
            let mut receipt_fence = None;
            if let Some(used) = reader
                .root_control_capacity(&command, receipt_credit)
                .await?
            {
                receipt_fence = used.receipt_fence();
                used.require(max, reserved)?;
            }
            if receipt_work && receipt_fence.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "original receipt capacity transition not proven; nothing appended",
                ));
            }
            require_deadline(&deadline, &mut latest)?;
            if ordinary {
                state.require_current_ordinary_floor(expected).await?;
            }
            require_deadline(&deadline, &mut latest)?;
            // An anchor or window may have expired in the queue even
            // while the Coordinator and request are still live. Replicate
            // the last checked dispatch sample so all voters apply it alike.
            if let (Some(at), Some(now)) = (dispatch_time(&mut command), latest) {
                *at = now;
            }
            let (id, response) = if let Some((vote, tail)) = receipt_fence {
                use futures_util::TryStreamExt;
                use openraft::{
                    errors::ClientWriteError, impls::leader_id_adv::LeaderId, raft::WriteOption,
                };
                // Pinned 0.10.2 enforces both preconditions in the actual
                // Raft core immediately before append, in one message.
                // No locally minted token or follower-side dependency.
                let option = WriteOption::<MetaConfig>::expect_leader(LeaderId {
                    term: vote.term,
                    node_id: vote.node_id,
                })
                .with_last_log_id(crate::codec::log_to_library(tail));
                let mut result = raft
                    .client_write_many([command], option)
                    .await
                    .map_err(|e| {
                        err(format!(
                            "original conditional receipt submission was not accepted: {e}"
                        ))
                    })?;
                let written = result
                    .try_next()
                    .await
                    .map_err(|e| err(format!("original conditional receipt result unknown: {e}")))?
                    .ok_or_else(|| err("original conditional receipt result unknown: no result"))?;
                let written = match written {
                    Ok(v) => v,
                    Err(e @ ClientWriteError::PreconditionFailed(_))
                    | Err(e @ ClientWriteError::ForwardToLeader(_)) => {
                        return Err(io::Error::new(
                            io::ErrorKind::WouldBlock,
                            format!("original receipt precondition rejected before append: {e}"),
                        ))
                    }
                    Err(e) => {
                        return Err(err(format!(
                            "original conditional receipt result unknown: {e}"
                        )))
                    }
                };
                let id = crate::codec::log_from_library(&written.log_id);
                if id.term != vote.term
                    || id.node_id != vote.node_id
                    || tail.index.checked_add(1) != Some(id.index)
                {
                    return Err(err(
                        "original conditional receipt committed identity differs",
                    ));
                }
                // Exactly one original command was submitted; no implicit
                // retry or second result can be interpreted as permission.
                if result
                    .try_next()
                    .await
                    .map_err(|e| {
                        err(format!(
                            "original conditional receipt stream outcome unknown: {e}"
                        ))
                    })?
                    .is_some()
                {
                    return Err(err("unexpected second original conditional receipt result"));
                }
                (id, written.response)
            } else {
                let reply = raft.client_write(command).await.map_err(err)?;
                (crate::codec::log_from_library(&reply.log_id), reply.data)
            };
            // After submission, deadline or lost response is UNCERTAIN.
            require_deadline(&deadline, &mut latest)
                .map_err(|_| err("root control reply outcome unknown after deadline"))?;
            Ok((id, response))
        });
        match until {
            Some(end) => tokio::time::timeout_at(end, task)
                .await
                .map_err(|_| err("root control submitted outcome unknown"))?
                .map_err(err)?,
            None => task.await.map_err(err)?,
        }
    }
}

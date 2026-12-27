//! Raft snapshot builder and floor hydration entry points on the replica.
use super::super::{err, ioerr, SnapshotData, SnapshotOwner};
use super::floor::{CapturePlan, CapturedSnapshot, FloorHydrationPlan, PreparedFloorArtifact};
use crate::{
    codec::MetaConfig,
    recovery_floor::{self, Gate as RecoveryGate},
    replica::{apply::ApplyCore, read::deadline::ReadDeadline, RaftReplica},
};
use openraft::{type_config::alias::SnapshotOf, RaftSnapshotBuilder};
use std::{io, sync::Arc};

pub struct SnapshotBuilder {
    core: ApplyCore,
    snapshots: Arc<SnapshotOwner>,
    captured: Option<io::Result<CapturedSnapshot>>,
}

impl RaftSnapshotBuilder<MetaConfig> for SnapshotBuilder {
    type SnapshotData = SnapshotData;
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<MetaConfig, SnapshotData>> {
        let data = self
            .captured
            .take()
            .ok_or_else(|| err("snapshot builder already consumed"))??;
        if data.floor.is_some() {
            return Err(err(
                "external floor hydration cannot run inside Raft snapshot builder",
            ));
        }
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| owner.select_built(inner, data))
            .await
    }
}

impl RaftReplica {
    /// Called by host outside the OpenRaft state-worker. The first actual
    /// with_state_machine call only obtains a local immutable plan.
    pub(crate) async fn plan_floor_hydration(
        &self,
        deadline: ReadDeadline,
    ) -> io::Result<Option<FloorHydrationPlan>> {
        let owner = self.snapshots.clone();
        let plan = self
            .core
            .run(move |inner| {
                if inner.live_recovery.get().is_none() {
                    return Err(err("floor hydration requires actual running host owner"));
                }
                owner.plan_capture(inner, false)
            })
            .await?;
        match plan {
            CapturePlan::Floor {
                context,
                facts,
                apply,
            } => {
                let configured = tokio::time::Instant::now()
                    .checked_add(context.recovery_timeout)
                    .ok_or_else(|| err("configured live recovery deadline overflow"))?;
                let deadline = ReadDeadline {
                    end: deadline.end.min(configured),
                    ..deadline
                };
                Ok(Some(FloorHydrationPlan {
                    owner: self.snapshots.clone(),
                    context,
                    facts,
                    apply,
                    deadline,
                }))
            }
            CapturePlan::Held => Ok(None),
        }
    }
    pub(crate) async fn publish_floor_hydration(
        &self,
        prepared: PreparedFloorArtifact,
    ) -> io::Result<()> {
        if !Arc::ptr_eq(&self.snapshots, &prepared.owner) {
            return Err(err("floor artifact belongs to another actual state owner"));
        }
        let PreparedFloorArtifact { owner, capture } = prepared;
        self.core
            .run(move |inner| owner.select_built(inner, capture).map(|_| ()))
            .await
    }
    pub(in crate::replica) fn failed_snapshot(&self, error: io::Error) -> SnapshotBuilder {
        SnapshotBuilder {
            core: self.core.clone(),
            snapshots: self.snapshots.clone(),
            captured: Some(Err(error)),
        }
    }

    pub(in crate::replica) async fn builder(&self) -> io::Result<Option<SnapshotBuilder>> {
        let owner = self.snapshots.clone();
        let capture = self
            .core
            .run(move |inner| {
                if let Some(context) = inner.live_recovery.get() {
                    let Some(facts) = owner.floor_facts(inner, context)? else {
                        return Ok(None);
                    };
                    let Some(floor) = facts.floor.as_ref() else {
                        return Ok(None);
                    };
                    let Some(current) = owner.selected_snapshot(inner)? else {
                        return Ok(None);
                    };
                    if floor
                        .backup
                        .require_selected_manifest(current.snapshot.manifest(), owner.limits)
                        .is_err()
                    {
                        return Ok(None);
                    }
                    let (data, _) = current.snapshot.into_parts();
                    return Ok(Some(CapturedSnapshot {
                        data,
                        floor: None,
                        already_selected: true,
                    }));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                match recovery_floor::selected(&view, None, owner.limits.membership)? {
                    RecoveryGate::Diagnostic => {
                        drop(view);
                        Ok(Some(CapturedSnapshot {
                            data: owner.capture(inner)?,
                            floor: None,
                            already_selected: false,
                        }))
                    }
                    _ => Ok(None),
                }
            })
            .await?;
        Ok(capture.map(|data| SnapshotBuilder {
            core: self.core.clone(),
            snapshots: self.snapshots.clone(),
            captured: Some(Ok(data)),
        }))
    }
}

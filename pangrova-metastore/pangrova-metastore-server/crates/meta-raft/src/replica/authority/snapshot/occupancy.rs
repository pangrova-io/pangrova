//! Reconcile observed authority records and reserved capacity with the
//! two budgets selected at the start of this generation scan.
use super::{checked_rev, err};
use meta_protocol::{
    coordinator::{self, CoordinatorRegistryBudget, CoordinatorRelativeValue},
    root::directory::{self, DirectoryBudget, DirectoryRelativeValue},
    snapshot::SnapshotManifest,
    state::RelativeValue,
};
use meta_storage::{Family, ReadView};
use std::io;

#[derive(Default)]
pub(super) struct Occupancy {
    coordinator: Option<CoordinatorRegistryBudget>,
    directory: Option<DirectoryBudget>,
    ca: [u64; 4],
    da: [u64; 5],
    actor_indexes: u64,
    reserved_group_bytes: u64,
}
impl Occupancy {
    pub(super) fn load(
        view: &ReadView<'_>,
        g: u64,
        manifest: &SnapshotManifest,
    ) -> io::Result<Self> {
        let c = view
            .read(
                Family::State,
                &coordinator::registry_budget_key(g).map_err(err)?,
            )
            .map_err(err)?;
        let d = view
            .read(
                Family::State,
                &directory::directory_budget_key(g).map_err(err)?,
            )
            .map_err(err)?;
        Ok(Self {
            coordinator: c
                .map(|raw| {
                    let (rev, budget) = CoordinatorRegistryBudget::decode(&raw).map_err(err)?;
                    checked_rev(rev, manifest)?;
                    Ok::<_, io::Error>(budget)
                })
                .transpose()?,
            directory: d
                .map(|raw| {
                    let (rev, budget) = DirectoryBudget::decode(&raw).map_err(err)?;
                    checked_rev(rev, manifest)?;
                    Ok::<_, io::Error>(budget)
                })
                .transpose()?,
            ..Self::default()
        })
    }
    pub(super) fn require_coordinator(&self) -> io::Result<()> {
        self.coordinator
            .as_ref()
            .map(|_| ())
            .ok_or_else(|| err("coordinator registry budget missing"))
    }
    pub(super) fn directory(&self) -> io::Result<&DirectoryBudget> {
        self.directory
            .as_ref()
            .ok_or_else(|| err("root directory budget missing"))
    }
    pub(super) fn record(
        &mut self,
        g: u64,
        value: &RelativeValue,
        key: usize,
        bytes: usize,
    ) -> io::Result<bool> {
        if matches!(value,RelativeValue::Directory(v) if matches!(v.value,DirectoryRelativeValue::ActorProcess(_)))
        {
            self.actor_indexes = self
                .actor_indexes
                .checked_add(1)
                .ok_or_else(|| err("root process index count overflow"))?;
            let amount = u64::try_from(
                key.checked_add(bytes)
                    .ok_or_else(|| err("root process occupancy overflow"))?,
            )
            .map_err(err)?;
            self.da[4] = self.da[4]
                .checked_add(amount)
                .ok_or_else(|| err("root process occupancy overflow"))?;
            return Ok(true);
        }
        if let RelativeValue::Directory(v) = value {
            if let DirectoryRelativeValue::GroupProvision(w) = &v.value {
                if let meta_protocol::group::provision::GroupProvisionWitness::Pending(p) = w {
                    self.da[0] = self.da[0]
                        .checked_add(1)
                        .ok_or_else(|| err("pending group count overflow"))?;
                    self.reserved_group_bytes = self
                        .reserved_group_bytes
                        .checked_add(
                            meta_protocol::group::provision::GroupProvisionWitness::reserved_bytes(
                                g, p,
                            )
                            .map_err(err)?,
                        )
                        .ok_or_else(|| err("pending group reserved bytes overflow"))?;
                }
                self.da[4] = self.da[4]
                    .checked_add(
                        u64::try_from(
                            key.checked_add(bytes)
                                .ok_or_else(|| err("group witness bytes overflow"))?,
                        )
                        .map_err(err)?,
                    )
                    .ok_or_else(|| err("group witness bytes overflow"))?;
                return Ok(true);
            }
        }
        let (used, which) = match value {
            RelativeValue::Coordinator(v) => (
                &mut self.ca[..],
                match &v.value {
                    CoordinatorRelativeValue::Member(_) => 0,
                    CoordinatorRelativeValue::Retired(_) => 1,
                    CoordinatorRelativeValue::Credential(_) => 2,
                    CoordinatorRelativeValue::Budget(_) => return Ok(false),
                },
            ),
            RelativeValue::Directory(v) => (
                &mut self.da[..],
                match &v.value {
                    DirectoryRelativeValue::Group(_) => 0,
                    DirectoryRelativeValue::GroupProvision(_) => {
                        return Err(err("group witness accounting branch"))
                    }
                    DirectoryRelativeValue::Scope(_) => 1,
                    DirectoryRelativeValue::Transfer(_) => 2,
                    DirectoryRelativeValue::Actor(_) => 3,
                    DirectoryRelativeValue::ActorProcess(_) => {
                        return Err(err("root actor process counter path"))
                    }
                    DirectoryRelativeValue::Budget(_)
                    | DirectoryRelativeValue::GenesisHistory(_)
                    | DirectoryRelativeValue::GroupCapacity(_)
                    | DirectoryRelativeValue::ScopeRecoveryPending(_)
                    | DirectoryRelativeValue::FloorAdvancePending(_)
                    | DirectoryRelativeValue::GroupRecoveryFloor(_)
                    | DirectoryRelativeValue::ScopeRecoveryQualified(_) => return Ok(false),
                },
            ),
            _ => return Ok(false),
        };
        used[which] = used[which]
            .checked_add(1)
            .ok_or_else(|| err("authority count overflow"))?;
        let amount = u64::try_from(
            key.checked_add(bytes)
                .ok_or_else(|| err("authority bytes overflow"))?,
        )
        .map_err(err)?;
        let last = used.len() - 1;
        used[last] = used[last]
            .checked_add(amount)
            .ok_or_else(|| err("authority occupancy overflow"))?;
        Ok(true)
    }
    pub(super) fn finish(self) -> io::Result<(u64, u64)> {
        let mut caps = [0u64; 2];
        if self.actor_indexes != self.da[3] {
            return Err(err("root actor process cardinality mismatch"));
        }
        if let Some(b) = &self.directory {
            if self.reserved_group_bytes != b.reserved_group_bytes {
                return Err(err("directory pending group byte reserve mismatch"));
            }
            caps[0] = b
                .max_actors
                .checked_add(
                    b.max_groups
                        .checked_sub(1)
                        .ok_or_else(|| err("directory group reserve invalid"))?,
                )
                .ok_or_else(|| err("directory future group count overflow"))?;
        } else if self.reserved_group_bytes != 0 {
            return Err(err("unowned pending group reservation"));
        }
        let c = self.coordinator.map(|b| {
            (
                vec![b.members, b.retired, b.credentials, b.bytes],
                vec![b.max_members, b.max_retired, b.max_credentials, b.max_bytes],
            )
        });
        let d = self.directory.map(|b| {
            (
                vec![b.groups, b.scopes, b.transfers, b.actors, b.bytes],
                vec![
                    b.max_groups,
                    b.max_scopes,
                    b.max_transfers,
                    b.max_actors,
                    b.max_bytes,
                ],
            )
        });
        for (b, used) in [(c, self.ca.as_slice()), (d, self.da.as_slice())] {
            match b {
                None if used.iter().all(|v| *v == 0) => (),
                Some((actual, max)) if actual == used => {
                    let (last, counts) = max
                        .split_last()
                        .ok_or_else(|| err("authority capacity list empty"))?;
                    for v in counts {
                        caps[0] = caps[0]
                            .checked_add(*v)
                            .ok_or_else(|| err("authority capacity count overflow"))?
                    }
                    caps[1] = caps[1]
                        .checked_add(*last)
                        .ok_or_else(|| err("authority capacity bytes overflow"))?;
                }
                _ => return Err(err("authority committed quota differs from actual records")),
            }
        }
        Ok((caps[0], caps[1]))
    }
}

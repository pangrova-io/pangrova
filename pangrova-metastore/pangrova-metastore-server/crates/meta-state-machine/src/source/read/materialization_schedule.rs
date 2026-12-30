// SPDX-License-Identifier: Apache-2.0
//! A timer cannot grant publication, execution, or replace an undrained
//! occurrence. Revalidate with the same selected storage view as the journal.
use super::*;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    source::{
        materialization::{
            Declaration, MaterializationCell as Cell, ScheduleLease, SchedulePhase, ScheduleRecord,
            ScheduleTerm, head_key, schedule_key,
        },
        query::ScheduledMaterialization,
    },
};

pub(in crate::source) struct MaterializationScheduleSelection {
    pub declaration: Box<Declaration>,
    pub schedule: Box<ScheduleRecord>,
    pub term: ScheduleTerm,
    pub until: InstantValue,
}

impl Selected<'_, '_> {
    pub(in crate::source) fn scheduled_materialization_until(
        &mut self,
        run: ScheduledMaterialization,
        owner: &sql::SqlOwner,
        process: Option<&published::DdlExecutionOwner>,
        now: InstantValue,
    ) -> io::Result<Option<InstantValue>> {
        Ok(self
            .scheduled_materialization(run, owner, process, now)?
            .map(|s| s.until))
    }

    pub(in crate::source) fn scheduled_materialization(
        &mut self,
        run: ScheduledMaterialization,
        owner: &sql::SqlOwner,
        process: Option<&published::DdlExecutionOwner>,
        now: InstantValue,
    ) -> io::Result<Option<MaterializationScheduleSelection>> {
        let Some((route, _)) = self.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
            return Ok(None);
        };
        let Some(term) = self.leadership(
            &route,
            LeadershipPurpose::MaintenanceControl,
            run.epoch,
            now,
        )?
        else {
            return Ok(None);
        };
        let holder = &term.holder;
        let id = &holder.identity;
        if run.occurrence > now
            || holder.generation != run.holder_generation
            || holder.token != run.holder_token
            || process.is_some_and(|p| {
                p.owner_id != id.coordinator_id
                    || p.owner_incarnation != id.incarnation
                    || p.execution_id != run.query_id()
            })
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(run.authorization_revision))
        {
            return Ok(None);
        }
        let g = self.generation;
        let Some((_, Cell::Schedule(schedule))) =
            self.table_cell(schedule_key(g, &owner.tenant, &run.incarnation).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some((_, Cell::Declared(declaration))) = self
            .table_cell(head_key(g, &schedule.catalog_incarnation, &schedule.name).map_err(err)?)?
        else {
            return Ok(None);
        };
        if declaration.identity.subject != *owner
            || declaration.identity.incarnation != run.incarnation
            || declaration.identity.catalog_incarnation != schedule.catalog_incarnation
            || declaration.identity.name != schedule.name
            || declaration.suspended
            || schedule.phase != SchedulePhase::Active
            || declaration.epoch != run.object_epoch
            || schedule.object_epoch != run.object_epoch
            || schedule.definition_revision != run.definition_revision
            || declaration.active.as_ref().map(|a| a.id) != Some(run.generation)
            || schedule.generation != Some(run.generation)
            || schedule.next_due != Some(run.occurrence)
            || schedule.occurrence().map_err(err)? != run.occurrence_sha256
        {
            return Ok(None);
        }
        let horizon = term.valid_through;
        let mut until = horizon;
        match &schedule.lease {
            None if schedule.version == run.schedule_version => (),
            Some(lease)
                if lease_matches(lease, run)
                    && !lease.revoked
                    && lease.published_generation.is_none()
                    && lease.expires_at > now =>
            {
                until = horizon.min(lease.expires_at);
            }
            _ => return Ok(None),
        }
        let Some(owned) = load_acl(self, &owner.tenant, &owner.principal)? else {
            return Ok(None);
        };
        let refs = owned.refs();
        let Ok(acl) = owned
            .view(&refs)
            .scope_privileges(&owner.principal, &owner.tenant)
        else {
            return Ok(None);
        };
        if !iceberg::covers_tables(
            &acl,
            &schedule.name.catalog,
            Some(&schedule.name.schema),
            "CREATE_TABLE",
        ) || !crate::source::apply::materialization::visible(
            self,
            &declaration.identity,
            &acl,
            "ALTER",
        )? || self.exhausted
        {
            return Ok(None);
        }
        Ok(Some(MaterializationScheduleSelection {
            declaration,
            schedule,
            term: ScheduleTerm {
                epoch: run.epoch as u64,
                holder_generation: run.holder_generation,
                holder_token: run.holder_token as u64,
                expires_at: horizon,
            },
            until,
        }))
    }

    /// Called only while the original journal acceptance is being inserted.
    /// The returned key/value must be in its same CAS batch; a replay never
    /// writes a new lease. The first writer cannot substitute an owner.
    pub(in crate::source) fn claim_scheduled_materialization(
        &mut self,
        run: ScheduledMaterialization,
        owner: &sql::SqlOwner,
        process: &published::DdlExecutionOwner,
        now: InstantValue,
        deadline: InstantValue,
        revision: u64,
    ) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
        let Some(selection) = self.scheduled_materialization(run, owner, Some(process), now)?
        else {
            return Ok(None);
        };
        let expiry = selection.until.min(deadline);
        if selection.schedule.lease.is_some() || expiry <= now {
            return Ok(None);
        }
        let next = selection
            .schedule
            .claim(
                run.schedule_version,
                selection.term,
                process.execution_id.clone(),
                now,
                expiry,
            )
            .map_err(err)?;
        let key = next.key(self.generation).map_err(err)?;
        let value = Cell::Schedule(Box::new(next))
            .encode(revision)
            .map_err(err)?;
        Ok(Some((key, value)))
    }
}

pub(in crate::source) fn lease_matches(
    lease: &ScheduleLease,
    run: ScheduledMaterialization,
) -> bool {
    lease.term.epoch == run.epoch as u64
        && lease.term.holder_generation == run.holder_generation
        && lease.term.holder_token == run.holder_token as u64
        && lease.occurrence == run.occurrence
        && lease.occurrence_sha256 == run.occurrence_sha256
        && lease.original_generation == run.generation
        && lease.original_object_epoch == run.object_epoch
        && lease.original_definition_revision == run.definition_revision
        && Some(lease.original_schedule_version) == run.schedule_version.checked_add(1)
        && lease.execution_id == run.query_id()
}

// SPDX-License-Identifier: Apache-2.0
//! The leadership term, definition, enrollment, ACL and next offset must agree in
//! the same view at freeze, enqueue, first execution and final publication.
use super::*;
use meta_common::digest::sha256;
use meta_protocol::{
    command::InstantValue,
    execution::owner::LeadershipPurpose,
    source::{
        query::ScheduledCdc,
        stream::{self, checkpoint},
    },
};

pub(in crate::source) struct CdcWindow {
    pub run: ScheduledCdc,
    pub until: InstantValue,
    pub enrollment: Box<checkpoint::Enrollment>,
    published_table: Option<[u8; 16]>,
}

impl CdcWindow {
    pub fn admits_table(&self, table: [u8; 16]) -> bool {
        self.published_table.is_none_or(|original| original == table)
    }
}

impl Selected<'_, '_> {
    pub(in crate::source) fn scheduled_cdc_until(
        &mut self,
        run: ScheduledCdc,
        subject: &sql::SqlOwner,
        process: Option<&published::DdlExecutionOwner>,
        now: InstantValue,
    ) -> io::Result<Option<InstantValue>> {
        Ok(self
            .scheduled_cdc_window(run, subject, process, now)?
            .map(|window| window.until))
    }

    pub(in crate::source) fn scheduled_cdc_window(
        &mut self,
        run: ScheduledCdc,
        subject: &sql::SqlOwner,
        process: Option<&published::DdlExecutionOwner>,
        now: InstantValue,
    ) -> io::Result<Option<CdcWindow>> {
        let Some((route, _)) = self.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
            return Ok(None);
        };
        let Some(term) =
            self.leadership(&route, LeadershipPurpose::MaintenanceControl, run.term, now)?
        else {
            return Ok(None);
        };
        let holder = &term.holder;
        let id = &holder.identity;
        if holder.generation != run.holder_generation
            || holder.token != run.holder_token
            || process.is_some_and(|p| {
                p.owner_id != id.coordinator_id || p.owner_incarnation != id.incarnation
            })
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(run.authorization_revision))
        {
            return Ok(None);
        }
        let g = self.generation;
        let Some(SourceCell::StreamCheckpoint(initial)) =
            self.source(checkpoint::key(g, &run.checkpoint).map_err(err)?)?
        else {
            return Ok(None);
        };
        if initial.identity.subject != *subject || initial.identity.checkpoint != run.checkpoint {
            return Ok(None);
        }
        let Some(head) =
            crate::source::stream::head(self, &subject.tenant, &initial.identity.name)?
        else {
            return Ok(None);
        };
        if head.identity != initial.identity
            || head.epoch != run.stream_epoch
            || head.suspended
            || head.original.content_sha256 != run.definition
        {
            return Ok(None);
        }
        let target = &initial.identity.table;
        let Some(acl) = load_acl(self, &subject.tenant, &subject.principal)? else {
            return Ok(None);
        };
        let refs = acl.refs();
        let view = acl.view(&refs);
        if view
            .require_active(&subject.principal, &subject.tenant)
            .is_err()
            || view.require_insert(&subject.principal, target).is_err()
            || !semantic::visible_catalog(self, &subject.tenant, &target.catalog)?
        {
            return Ok(None);
        }
        let Some(part) = initial
            .partitions
            .iter()
            .find(|p| p.partition == run.partition && sha256(p.topic.as_bytes()) == run.topic)
        else {
            return Ok(None);
        };
        let mut next = part.next;
        let mut published_table = None;
        if let Some(row) = self.source(stream::progress_key(g, &run.checkpoint).map_err(err)?)? {
            let SourceCell::Stream(row) = row else {
                return Err(err("invalid stream progress cell"));
            };
            let stream::Cell::Progress(progress) = *row else {
                return Err(err("invalid stream progress index"));
            };
            if !progress.matches_enrollment(&initial) {
                return Ok(None);
            }
            published_table = Some(progress.table_uuid);
            if let Some(point) = progress
                .points
                .iter()
                .find(|p| p.topic == part.topic && p.partition == run.partition)
            {
                next = point.next;
            }
        }
        Ok((!self.exhausted && next == run.start).then_some(CdcWindow {
            run,
            until: term.valid_through,
            enrollment: initial,
            published_table,
        }))
    }
}

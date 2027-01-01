//! Verify the durable original SQL read pin and the Worker-attested final descriptor before handoff.
use super::*;
use meta_protocol::source::{
    lance::{read_control, reader},
    task::{OriginalTaskOwner, OriginalTaskSource},
};
impl Selected<'_, '_> {
    /// The first signature is for the original immutable source plan, before the final SQL fingerprint
    /// exists. A quality request may use it only *after* the genuine Worker cohort elected that exact
    /// fingerprint. This grants no ability to mint a second statement or bypass a measured rule.
    pub(in crate::source) fn blob_plan_quality(
        &mut self,
        q: &meta_protocol::source::quality::WriteQualityQuery,
        subject: meta_protocol::index::Hash,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<bool> {
        let g = self.generation;
        let id = &q.owner.execution_id;
        let target = &q.scope.target;
        let Some(SourceCell::TaskPlan(plan)) =
            self.source(published::original_task_plan_key(g, id).map_err(err)?)?
        else {
            return Ok(false);
        };
        let Ok(source) = plan.source.lance() else {
            return Ok(false);
        };
        if plan.commitment().map_err(err)? != subject
            || plan.execution != *id
            || plan.principal != q.scope.principal
            || plan.owner != q.owner.owner_id
            || plan.owner_incarnation != q.owner.owner_incarnation
            || plan.fence != q.owner.fence
            || plan.coordinator_certificate_sha256 != q.owner.coordinator_certificate_sha256
            || plan.coordinator_enrollment_revision != q.owner.coordinator_enrollment_revision
            || source.table.tenant != target.tenant
            || source.table.catalog != target.catalog
            || source.table.schema != target.schema
            || source.table.table != target.table
            || source.deployment_incarnation != target.catalog_incarnation
            || source.deployment_revision != q.scope.catalog_revision
            || source.table_uuid().map_err(err)? != target.table_uuid
            || plan.base_head_revision != q.expected_head_revision
        {
            return Ok(false);
        }
        let Some(SourceCell::Head(head)) =
            self.source(published::source_head_key(g, source).map_err(err)?)?
        else {
            return Ok(false);
        };
        let Some(SourceCell::Journal(j)) =
            self.source(published::original_journal_key(g, id).map_err(err)?)?
        else {
            return Ok(false);
        };
        if j.fingerprint != q.commit_fingerprint
            || j.state != published::WriteState::Pending
            || plan.require_head(&head).is_err()
        {
            return Ok(false);
        }
        let eligible = if head.version == 0 {
            self.original_lance_genesis(&head)?.is_some()
        } else {
            self.positive_sql_blob(&head, now)?
        };
        Ok(eligible && self.has_sql_blob_election(&head, &j, now)? && !self.exhausted)
    }

    pub(in crate::source) fn original_retained_task(
        &mut self,
        owner: &OriginalTaskOwner,
        head: &published::SourceHead,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<bool> {
        if matches!(owner.source, OriginalTaskSource::LanceRetainedFile { .. }) {
            return super::super::apply::stage_import::retained::require_file(self, owner, head, now, None);
        }
        let OriginalTaskSource::LanceRetainedMedia(m) = &owner.source else {
            return Ok(true);
        };
        let id = &owner.execution;
        let g = self.generation;
        if head.source != m.source || owner.require_head(head).is_err() {
            return Ok(false);
        }
        let Some(SourceCell::LanceBlobReader(v)) = self.source(
            reader::selected_key(g, id, &m.source.table, head.version, m.field, 2).map_err(err)?,
        )?
        else {
            return Ok(false);
        };
        let reader::Cell::Owner(pin) = *v else {
            return Ok(false);
        };
        let r = &pin.intent;
        let o = &r.owner;
        let Some(admission) = self.admission(id.as_bytes())? else {
            return Ok(false);
        };
        if o.execution_id != *id
            || o.owner_id != owner.owner
            || o.owner_incarnation != owner.owner_incarnation
            || o.fence != owner.fence
            || o.coordinator_certificate_sha256 != owner.coordinator_certificate_sha256
            || o.coordinator_enrollment_revision != owner.coordinator_enrollment_revision
            || r.actor != admission.owner
            || r.actor.principal != owner.principal
            || r.actor.tenant != m.source.table.tenant
            || admission.origin.maintenance_term().is_some()
            || admission.commitment().map_err(err)? != owner.query_admission_sha256
            || admission.expires_at <= now
            || r.table != m.source.table
            || r.incarnation != m.source.deployment_incarnation
            || r.catalog_revision != m.source.deployment_revision
            || r.uuid != m.source.table_uuid().map_err(err)?
            || r.version != head.version
            || r.field != m.field
            || r.purpose != 2
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(r.authorization_revision))
            || super::super::apply::lance_blob_reader::current(self, r, now)?
                .as_ref()
                .map(|(_, v)| v)
                != Some(&pin)
        {
            return Ok(false);
        }
        let Some((at, SourceCell::LanceBlobReadControl(v))) =
            self.table_cell::<SourceCell>(read_control::owner_key(g, id).map_err(err)?)?
        else {
            return Ok(false);
        };
        let mut v = *v;
        let t = &v.original.ticket;
        if v.reverse
            || t.reader != *r
            || t.opcode != 28
            || t.grant != read_control::Grant::Sql(pin.digest().map_err(err)?)
            || v.original.phase != read_control::Phase::Joined(m.joined_plan)
        {
            return Ok(false);
        }
        v.reverse = true;
        let reverse = SourceCell::LanceBlobReadControl(Box::new(v));
        Ok(
            self.table_cell::<SourceCell>(reverse.key(g).map_err(err)?)? == Some((at, reverse))
                && !self.exhausted,
        )
    }
}

//! Verify the durable original SQL read pin and the Worker-attested final descriptor before handoff.
use super::*;
use meta_protocol::source::{
    lance::{read_control, reader},
    task::{OriginalTaskOwner, OriginalTaskSource},
};
impl Selected<'_, '_> {
    /// The signed plan precedes the Worker selection. Reopen both the exact
    /// retained source pin and the authorized target in this same view.
    pub(in crate::source) fn permits_file_subject(
        &mut self,
        subject: &SourceSubjectAttestation,
        route: &MetaScopeRoute,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<bool> {
        let Some(plan) = subject.file_plan() else { return Ok(true) };
        let OriginalTaskSource::LanceRetainedFile { target, .. } = &plan.source else {
            return Ok(false);
        };
        let Some((_, admission, receipt)) =
            read::live_freeze(self, route, &subject.query_operation_id, now)?
        else { return Ok(false) };
        let freeze = meta_protocol::source::query::FreezeQueryIntent {
            actor: sql::SessionActor {
                owner: admission.owner.clone(),
                issuer_certificate_sha256: subject.issuer_certificate_sha256,
                enrollment_revision: subject.issuer_enrollment_revision,
            },
            query_operation_id: subject.query_operation_id.clone(),
            origin: meta_protocol::source::query::QueryOrigin::Ordinary,
            raw_request_fingerprint: admission.raw_request_fingerprint,
            effective_properties: sql::SqlProperties(Vec::new()),
        };
        if admission.require_intent(&freeze).is_err()
            || publication::require_freeze_outcome(&admission, &receipt).is_err()
            || !live_query_issuer(self, &freeze, route, now)?
            || receipt.intent_sha256 != SourceAuthorityCommand::intent_digest(
                SECURITY_SOURCE_PUBLICATION_SCOPE, &freeze.shared_operation_id().map_err(err)?,
                receipt.absolute_deadline, &SourceIntent::FreezeQuery(freeze),
            ).map_err(err)?
        {
            return Ok(false);
        }
        let owner = published::DdlExecutionOwner {
            execution_id: plan.execution.clone(),
            owner_id: plan.owner.clone(),
            owner_incarnation: plan.owner_incarnation.clone(),
            fence: plan.fence,
            coordinator_certificate_sha256: plan.coordinator_certificate_sha256,
            coordinator_enrollment_revision: plan.coordinator_enrollment_revision,
        };
        let Some(live) = self.ddl_owner(&owner, route, now)? else { return Ok(false) };
        // Issuance precedes task dispatch. Coordinator work is reserved exactly
        // once later, after election, by the write quality gate.
        if live.anchor.query_tenant.as_deref() != Some(subject.tenant.as_str())
            || live.anchor.quality_parent.is_some()
            || live.anchor.coordinator_work.is_some()
        {
            return Ok(false);
        }
        let Some(acl) = load_acl(self, &subject.tenant, &subject.principal)? else {
            return Ok(false);
        };
        if acl.view(&acl.refs()).require_insert(&subject.principal, &target.table).is_err()
            || !self.lance_scope(&acl.view(&acl.refs()), &target.table, &subject.principal, &["INSERT"])? {
            return Ok(false);
        }
        let key = catalog::catalog_current_key(self.generation, &target.table.catalog).map_err(err)?;
        let Some(CatalogCell::Current(catalog)) = self.catalog(key)? else { return Ok(false) };
        if catalog.require_lance_source(&target.table, &target.deployment_incarnation,
                target.deployment_revision, &target.dataset_uri).is_err() {
            return Ok(false);
        }
        let key = published::source_head_key(self.generation, target).map_err(err)?;
        let Some(SourceCell::Head(head)) = self.source(key)? else { return Ok(false) };
        self.original_retained_task(&plan.authority, &head, now)
    }

    /// The first signature is for the original immutable source plan, before the final SQL fingerprint
    /// exists. A quality request may use it only *after* the genuine Worker cohort elected that exact
    /// fingerprint. This grants no ability to mint a second statement or bypass a measured rule.
    pub(in crate::source) fn blob_plan_quality(
        &mut self,
        q: &meta_protocol::source::quality::WriteQualityQuery,
        subject: &SourceSubjectAttestation,
        now: meta_protocol::command::InstantValue,
    ) -> io::Result<bool> {
        let g = self.generation;
        let id = &q.owner.execution_id;
        let Some(SourceCell::TaskPlan(plan)) =
            self.source(published::original_task_plan_key(g, id).map_err(err)?)?
        else {
            return Ok(false);
        };
        let Ok(source) = plan.source.lance() else { return Ok(false) };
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
        if !crate::source::quality::matches_blob_plan(q, subject, &plan, &j)?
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

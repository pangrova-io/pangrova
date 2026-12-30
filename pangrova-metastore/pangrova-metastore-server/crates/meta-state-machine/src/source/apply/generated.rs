// SPDX-License-Identifier: Apache-2.0
//! Publish the immutable result manifest for exactly one journaled append.
//! Each transfer step rechecks the live maintenance term and the original
//! principal's explicit read policy in the same snapshot as the chosen work.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorPurpose,
    execution::owner::LeadershipPurpose,
    managed::iceberg::{GeneratedWork, ManagedIcebergCatalogAction, ManagedIcebergCatalogIntent},
    object::transfer::{OriginalAction, OriginalTransferCuts},
    source::{
        generated::{self, Intent, Publication},
        input::FrameTransferPhase,
    },
};

pub(in crate::source) fn readable(
    selected: &mut Selected<'_, '_>,
    original: &ManagedIcebergCatalogIntent,
    work: &GeneratedWork,
    revision: u64,
) -> io::Result<bool> {
    let ManagedIcebergCatalogAction::CommitTable {
        namespace,
        table,
        next_metadata_location,
        permit: Some(permit),
        ..
    } = &original.action
    else {
        return Ok(false);
    };
    let Some(append) = &permit.generated else {
        return Ok(false);
    };
    let g = selected.generation;
    let tenant = &work.tenant;
    let principal = &original.principal;
    let Some(CatalogCell::Current(c)) =
        selected.catalog(catalog::catalog_current_key(g, &original.catalog).map_err(err)?)?
    else {
        return Ok(false);
    };
    if c.incarnation != original.catalog_incarnation
        || c.revision != original.catalog_revision
        || !iceberg::serving(&c, tenant)
        || revision < permit.authorization_revision
    {
        return Ok(false);
    }
    let Some(current) = iceberg::identity::resolve(
        selected,
        tenant,
        &original.catalog,
        &c.incarnation,
        c.revision,
        namespace,
        table,
        None,
    )?
    else {
        return Ok(false);
    };
    if current.table_uuid != work.table_uuid
        || current.head_revision != work.head_revision
        || current.metadata_location != *next_metadata_location
        || current.generated.as_deref() != Some(&append.head)
        || current.column_tags.requires_mask()
    {
        return Ok(false);
    }
    let Some(owned) = load_acl(selected, tenant, principal)? else {
        return Ok(false);
    };
    let roles = owned.refs();
    let view = owned.view(&roles);
    let Ok(scope) = view.scope_privileges(principal, tenant) else {
        return Ok(false);
    };
    if !["SELECT", "INSERT", "ALTER"]
        .iter()
        .all(|p| iceberg::covers_tables(&scope, &original.catalog, Some(namespace), p))
    {
        return Ok(false);
    }
    // A generated-write policy alone never conveys access to the new rows.
    let Some(policy) = selected.table_read_policy(&current, &owned, principal, revision)? else {
        return Ok(false);
    };
    if policy.metadata != append.head.metadata
        || policy.members.is_empty()
        || !append
            .head
            .snapshot
            .is_some_and(|(id, _)| id == policy.snapshot_id)
        || policy.row_filter.is_some()
        || policy.columns.is_empty()
        || policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
    {
        return Ok(false);
    }
    for binding in &append.head.models {
        if !view.covers_model(&binding.name, false) {
            return Ok(false);
        }
        let key = meta_protocol::source::embedding::key(g, tenant, &binding.name).map_err(err)?;
        let Some(SourceCell::Embedding(model)) = selected.source(key)? else {
            return Ok(false);
        };
        if !binding.matches(&model).map_err(err)? {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(SourceAuthorization, GeneratedWork)>> {
    let Some(policy) = selected.source_policy()? else {
        return Ok(None);
    };
    if intent
        .manifest
        .require_policy(&policy.frame_provider)
        .is_err()
    {
        return Ok(None);
    }
    let principal = meta_protocol::source::generation::append::Principal {
        certificate: intent.certificate,
        enrollment: intent.enrollment,
        holder: intent.holder.clone(),
        term: intent.term,
        revision: intent.revision,
    };
    let Some((access, work, link)) = authorize_original(
        selected,
        &principal,
        &intent.manifest.query,
        intent.manifest.proposal,
        target,
        now,
    )?
    else {
        return Ok(None);
    };
    if matches!(intent.action, OriginalAction::Reserve) {
        let Some(defs) = &intent.definitions else {
            return Ok(None);
        };
        let Some(bytes) = super::generation::append::final_manifest(selected, &work, &link, defs)?
        else {
            return Ok(None);
        };
        if intent.manifest.build != meta_protocol::source::generation::append::build_digest(&bytes)
            || intent.manifest.target.content_sha256 != meta_common::digest::sha256(&bytes)
            || intent.manifest.target.size_bytes != bytes.len() as i64
        {
            return Ok(None);
        }
    }
    Ok(Some((access, work)))
}

pub(in crate::source) fn authorize_original(
    selected: &mut Selected<'_, '_>,
    principal: &meta_protocol::source::generation::append::Principal,
    query: &str,
    proposal: [u8; 32],
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<
    Option<(
        SourceAuthorization,
        GeneratedWork,
        meta_protocol::journal::acceptance::JournalWriteCommit,
    )>,
> {
    let holder = &principal.holder;
    let Some(ready) = selected.coordinator_owner_purpose(
        principal.certificate,
        principal.enrollment,
        &holder.identity.coordinator_id,
        &holder.identity.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let Some(term) = selected.leadership(
        target,
        LeadershipPurpose::MaintenanceControl,
        principal.term,
        now,
    )?
    else {
        return Ok(None);
    };
    if term.holder != *holder {
        return Ok(None);
    }
    let Some(link) = journal::write::committed(selected, query)? else {
        return Ok(None);
    };
    let Some(work) = link.generated_work().map_err(err)? else {
        return Ok(None);
    };
    if work.owner.execution_id != query || work.proposal_sha256 != proposal {
        return Ok(None);
    }
    let Some((version, SourceCell::GeneratedWork(seed))) =
        selected.table_cell(work.key(selected.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    if *seed != work
        || version != link.committed_at.index
        || !readable(
            selected,
            link.generated_original().map_err(err)?,
            &work,
            principal.revision,
        )?
    {
        return Ok(None);
    }
    Ok(Some((
        SourceAuthorization {
            expires_at: Some(ready.min(term.valid_through)),
        },
        work,
        link,
    )))
}

impl Transition<'_> {
    pub(super) fn publish_generated(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, work)) = authorize(selected, intent, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let key = generated::key(selected.generation, &work).map_err(err)?;
        let old = selected.table_cell(key.clone())?;
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let slot = match (old, &intent.action) {
            (None, OriginalAction::Reserve) => Box::new(Publication {
                work,
                manifest: intent.manifest.clone(),
                reserved: self.applied,
                phase: FrameTransferPhase::Reserved,
                cuts: OriginalTransferCuts::reserved(),
                published: None,
            }),
            (Some((_, SourceCell::GeneratedPublication(mut row))), action)
                if row.work == work
                    && row.manifest == intent.manifest
                    && row.latest().at_or_before(selected.applied) =>
            {
                row.advance(action, cmd.intent_sha256, self.applied)
                    .map_err(|_| conflict())?;
                row
            }
            _ => return Err(conflict()),
        };
        let applied_revision = self.applied.index;
        let value = SourceCell::GeneratedPublication(slot)
            .encode(applied_revision)
            .map_err(err)?;
        let digest = cmd
            .operation_id
            .as_slice()
            .try_into()
            .map_err(|_| err("invalid generated operation"))?;
        Ok(Mutation {
            changes: vec![Change::Put(key, value)],
            entered_now: matches!(intent.action, OriginalAction::Start),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::GeneratedPublication(digest),
            },
        })
    }
}

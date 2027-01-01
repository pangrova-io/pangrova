// SPDX-License-Identifier: Apache-2.0
//! A stale read may fail an ALTER, never authorize a different incarnation,
//! kind, provider or model contract under the same logical name.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::ai_model::{Intent, Model},
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some(expiry) = selected.coordinator_owner_purpose(
        intent.certificate,
        intent.enrollment,
        &intent.coordinator,
        &intent.incarnation,
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let tenant = &intent.model.tenant;
    let Some(owner) = load_acl(selected, tenant, &intent.principal)? else {
        return Ok(None);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    Ok((!selected.exhausted
        && acl.require_active(&intent.principal, tenant).is_ok()
        && acl.covers_model(&intent.model.name, true))
    .then_some(expiry))
}

fn accepts(current: Option<&Model>, intent: &Intent) -> io::Result<bool> {
    let next = &intent.model;
    next.digest().map_err(err)?;
    Ok(match (current, intent.predecessor) {
        (None, None) => next.version == 0,
        (Some(old), Some(digest)) => {
            old.tenant == next.tenant
                && old.name == next.name
                && old.kind == next.kind
                && old.incarnation == next.incarnation
                && old.version.checked_add(1) == Some(next.version)
                && old.provider == next.provider
                && old.model == next.model
                && old.capabilities == next.capabilities
                && old.max_output_tokens == next.max_output_tokens
                && old.max_media_bytes == next.max_media_bytes
                && old.digest().map_err(err)? == digest
        }
        _ => false,
    })
}

impl Transition<'_> {
    pub(super) fn ai_model(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let model = &intent.model;
        let key = model.key(selected.generation).map_err(err)?;
        let current = match selected.source(key)? {
            Some(SourceCell::AiModel(row)) => Some(row),
            None => None,
            // A legacy embedding model owns the same logical name.
            Some(SourceCell::Embedding(_)) => {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict))
            }
            Some(_) => return Err(err("unexpected model record").into()),
        };
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        if !accepts(current.as_deref(), intent)? {
            return Err(conflict());
        }
        let revision = self.applied.index;
        let changes = selected
            .plan_row(current.as_deref(), Some(model), revision)?
            .ok_or_else(conflict)?;
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::AiModel(model.digest().map_err(err)?),
            },
        })
    }
}

// SPDX-License-Identifier: Apache-2.0
//! COPY source issuance, redemption and custody are selected from the same
//! immutable authorization view. Redelivery inherits a sealed root only.
use super::*;
use import::{CopyAction, CopyOwner, CopyRequest, CopyRow};
use meta_protocol::root::directory::EXECUTION_OWNER_SCOPE;

pub(super) struct Selection {
    pub expiry: InstantValue,
    pub row: CopyRow,
    pub changed: bool,
}
fn existing(selected: &mut Selected<'_, '_>, key: Vec<u8>) -> io::Result<Option<CopyRow>> {
    match selected.source(key)? {
        Some(SourceCell::CopySource(row)) => Ok(Some(*row)),
        None => Ok(None),
        _ => Err(err("foreign COPY admission")),
    }
}

fn allowed(d: &meta_protocol::source::file::StorageProfileDefinition, url: &str) -> bool {
    let endpoint = d.endpoint.strip_prefix("https://").or_else(|| {
        d.endpoint.strip_prefix("http://").filter(|v| {
            let host = v.trim_end_matches('/').split(':').next();
            matches!(host, Some("localhost" | "127.0.0.1"))
        })
    });
    if d.storage_type != FileStorageType::S3
        || endpoint.is_none_or(|s| {
            s.is_empty()
                || s.strip_suffix('/')
                    .unwrap_or(s)
                    .contains(['@', '?', '#', '/'])
        })
    {
        return false;
    }
    let Some(path) = url.strip_prefix(&format!("s3://{}/", d.bucket)) else {
        return false;
    };
    if path.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return false;
    }
    let prefix = d.prefix.strip_suffix('/').unwrap_or(&d.prefix);
    prefix.is_empty() || path.starts_with(&format!("{prefix}/")) || path == d.prefix
}

pub(super) fn select(
    selected: &mut Selected<'_, '_>,
    q: &CopyRequest,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<Selection>> {
    let a = &q.actor;
    let Some(owned) = selected.ddl_owner(&a.owner, target, now)? else {
        return Ok(None);
    };
    let expiry = a
        .expires()
        .min(owned.member_expires_at)
        .min(owned.anchor.anchor.expires_at);
    if expiry <= now
        || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
        || owned.execution_route.authority_epoch != a.epoch
        || owned.anchor.query_tenant.as_deref() != Some(a.tenant.as_str())
        || !active_tenant_member(selected, &a.tenant, &a.principal)?
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(acl)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let g = selected.generation;
    let old = existing(selected, a.key(g).map_err(err)?)?;
    let parent = match &q.action {
        CopyAction::Frozen(id) => Some(id),
        _ => old.as_ref().and_then(|r| r.parent.as_ref()),
    };
    let root = if let Some(id) = parent {
        let Some(r) = existing(
            selected,
            import::copy_key(g, &a.owner.execution_id, id).map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        if old.as_ref().is_some_and(|v| !v.inherits(&r)) {
            return Ok(None);
        }
        Some(r)
    } else {
        None
    };
    let Ok(row) = CopyRow::apply(old.clone(), q, acl, root) else {
        return Ok(None);
    };
    if !authorized(selected, &row)? {
        return Ok(None);
    }
    Ok(Some(Selection {
        expiry,
        changed: old.as_ref() != Some(&row),
        row,
    }))
}

fn authorized(selected: &mut Selected<'_, '_>, row: &CopyRow) -> io::Result<bool> {
    let a = &row.actor;
    let g = selected.generation;
    let t = &row.target;
    let Some(profile) = file::registry::current_profile(g, &t.name, |k| selected.source(k))? else {
        return Ok(false);
    };
    if t.incarnation != profile.incarnation_id
        || t.revision != profile.revision
        || !allowed(&profile.definition, &t.url)
    {
        return Ok(false);
    }
    let Some(permissions) = load_acl(selected, &a.tenant, &a.principal)? else {
        return Ok(false);
    };
    let refs = permissions.refs();
    let acl = permissions.view(&refs);
    if acl
        .require_file_acl(
            &a.principal,
            &a.tenant,
            &FileAclCheck {
                object: FileAclObject::StorageProfile,
                privilege: "READ_STORAGE_PROFILE".into(),
                catalog: None,
                schema: None,
                name: Some(t.name.clone()),
            },
        )
        .is_err()
        || selected.exhausted
    {
        return Ok(false);
    }
    Ok(true)
}

/// The recovery fence can read an already staged root. A new ticket, source
/// GET or data upload still requires an ordinary live execution.
pub(super) fn recover(
    selected: &mut Selected<'_, '_>,
    a: &CopyOwner,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(CopyRow, InstantValue)>> {
    let o = &a.owner;
    let Some(expires) = selected.coordinator_owner_purpose(
        o.coordinator_certificate_sha256,
        o.coordinator_enrollment_revision,
        &o.owner_id,
        &o.owner_incarnation,
        target,
        now,
        meta_protocol::coordinator::CoordinatorPurpose::ExistingExecutionRead,
    )?
    else {
        return Ok(None);
    };
    let Some((route, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    let Some((_, anchor)) = selected.execution_anchor(&o.execution_id, |v| {
        v.owner_id == o.owner_id
            && v.owner_incarnation == o.owner_incarnation
            && v.fencing_token == o.fence
    })?
    else {
        return Ok(None);
    };
    let expiry = expires.min(a.expires()).min(anchor.anchor.expires_at);
    if expiry <= now
        || anchor.anchor.acquired_at > now
        || anchor.retired
        || anchor.recovery_drain_state != 1
        || anchor.quality_parent.is_some()
        || anchor.coordinator_work_pending()
        || anchor.query_tenant.as_deref() != Some(a.tenant.as_str())
        || route.authority_epoch != a.epoch
        || route.cluster_incarnation != target.cluster_incarnation
        || route.group_id != target.group_id
        || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
        || !active_tenant_member(selected, &a.tenant, &a.principal)?
    {
        return Ok(None);
    }
    let Some(root) = existing(selected, a.key(selected.generation).map_err(err)?)? else {
        return Ok(None);
    };
    if root.parent.is_some()
        || root.proof.is_none()
        || root.actor.owner.fence >= o.fence
        || root.actor.tenant != a.tenant
        || root.actor.principal != a.principal
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(root.acl))
        || !authorized(selected, &root)?
    {
        return Ok(None);
    }
    Ok(Some((root, expiry)))
}

impl Transition<'_> {
    pub(super) fn copy_source(
        &mut self,
        selected: &mut Selected<'_, '_>,
        q: &CopyRequest,
        request: &import::Request,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let state = select(selected, q, &cmd.route, cmd.observed_at)?.ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let applied_revision = self.applied.index;
        let changes = if state.changed {
            source_rows(
                selected.generation,
                applied_revision,
                vec![SourceCell::CopySource(Box::new(state.row))],
            )?
        } else {
            vec![]
        };
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::StageImport(request.digest().map_err(err)?),
            },
        })
    }
}

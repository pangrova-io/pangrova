// SPDX-License-Identifier: Apache-2.0
//! Feature definitions, publication epochs and atomic Generation export submissions.
use super::*;
use crate::source::table::LogicalRow;
use meta_protocol::{
    command::InstantValue,
    source::feature::{Command, Key, Row, Value},
    storage::PersistedStoredMembership,
};

impl LogicalRow for Row {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        vec![SourceCell::FeatureCatalog(Box::new(self.clone()))]
    }
}
fn lookup(selected: &mut Selected<'_, '_>, key: &Key) -> io::Result<Option<(u64, Row)>> {
    let encoded = key.key(selected.generation).map_err(err)?;
    match selected.table_cell::<SourceCell>(encoded)? {
        None => Ok(None),
        Some((revision, SourceCell::FeatureCatalog(row))) => Ok(Some((revision, *row))),
        _ => Err(err("invalid Feature Catalog key")),
    }
}

pub fn read_feature_catalog(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    key: &Key,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Option<(u64, Row)>>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let row = lookup(&mut selected, key)?;
    Ok((!selected.exhausted).then_some(row))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Command,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some(until) = selected.coordinator_owner_purpose(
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
    let row = &intent.row;
    let key = &row.id;
    let Some(owner) = load_acl(selected, &key.tenant, &row.principal)? else {
        return Ok(None);
    };
    let refs = owner.refs();
    let acl = owner.view(&refs);
    let allowed = |catalog: &str, schema: &str, table: &str, right: &str| {
        acl.require_scope_privilege(
            &row.principal,
            &key.tenant,
            catalog,
            Some(schema),
            Some(table),
            right,
        )
        .is_ok()
    };
    let permission = if matches!(row.value, Value::Definition { .. }) {
        "CREATE_TABLE"
    } else {
        "ALTER"
    };
    if !allowed(&key.catalog, &key.schema, &key.name, permission) {
        return Ok(None);
    }
    // Read the immutable source from the selected authority. A publisher cannot substitute a new source.
    let definition = match &row.value {
        Value::Definition { .. } => None,
        _ => lookup(selected, &row.definition())?,
    };
    let source = match definition
        .as_ref()
        .map(|(_, r)| &r.value)
        .unwrap_or(&row.value)
    {
        Value::Definition { source, .. } => source,
        _ => return Ok(None),
    };
    let mut segments = source.split('.');
    let (Some(c), Some(s), Some(t), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return Ok(None);
    };
    if !allowed(c, s, t, "SELECT") {
        return Ok(None);
    }
    if let Some(build) = &intent.build {
        for p in &build.permissions {
            if !allowed(&p.catalog, &p.schema, &p.table, &p.privilege) {
                return Ok(None);
            }
        }
    }
    Ok((!selected.exhausted).then_some(until))
}

// A create only accepts an absent key. The epoch carried by a publication is its next epoch.
fn can_write(old: Option<&Value>, next: &Value) -> bool {
    match (old, next) {
        (None, Value::Definition { .. } | Value::Export { .. } | Value::Head { epoch: 1, .. }) => {
            true
        }
        (Some(Value::Head { epoch, .. }), Value::Head { epoch: next, .. }) => {
            epoch.checked_add(1) == Some(*next)
        }
        _ => false,
    }
}
impl Transition<'_> {
    pub(super) fn feature_catalog(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let old = lookup(selected, &intent.row.id)?;
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        if !can_write(old.as_ref().map(|(_, r)| &r.value), &intent.row.value) {
            return Err(conflict());
        }
        let revision = self.applied.index;
        let mut changes = selected
            .plan_row(old.as_ref().map(|(_, r)| r), Some(&intent.row), revision)?
            .ok_or_else(conflict)?;
        if let Some(submission) = &intent.build {
            let build = super::generation::create(selected, submission, revision)?;
            // A different operation must never attach a previously submitted job.
            if build.is_empty() {
                return Err(conflict());
            }
            changes.extend(build);
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::FeatureCatalog(
                    intent
                        .operation_id()
                        .map_err(err)?
                        .try_into()
                        .map_err(|_| err("invalid Feature Catalog operation"))?,
                ),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn first_publish_and_each_successor_have_one_predecessor() {
        let head = |epoch| Value::Head { active: 9, epoch };
        assert!(can_write(None, &head(1)));
        assert!(!can_write(None, &head(2)));
        assert!(can_write(Some(&head(1)), &head(2)));
        for epoch in [1, 3, u64::MAX] {
            assert!(!can_write(Some(&head(1)), &head(epoch)));
        }
        let row = Value::Definition {
            source: "a.b.c".into(),
            document: vec![1],
        };
        assert!(can_write(None, &row));
        assert!(!can_write(Some(&row), &row));
        assert!(!can_write(Some(&row), &head(1)));
    }
}

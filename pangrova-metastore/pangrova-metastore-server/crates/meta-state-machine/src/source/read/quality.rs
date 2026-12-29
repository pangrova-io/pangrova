// SPDX-License-Identifier: Apache-2.0
//! SHOW and RUN never disclose a peer's definitions. Scan only the issuer's index,
//! pin the current ACL and table, and reject an expired or detached continuation.
mod gate;
use super::*;
use crate::source::quality::{binding, VerifiedTableRoot};
pub use gate::read_write_quality_rules;
use meta_protocol::{
    command::InstantValue,
    source::{quality::*, transport::SourceTransportActor},
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub fn read_quality_rules(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    selector: &QualitySelector,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<QualityRead>> {
    if selector.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let (scope, query) = match selector {
        QualitySelector::Page(scope, query) => (scope, query),
        QualitySelector::Resolve {
            name,
            incarnation,
            catalog_revision,
            principal,
            authorization_revision,
        } => {
            let Some(valid_through) =
                selected_reader_deadline(&mut selected, target, transport, now)?
            else {
                return Ok(None);
            };
            if selected.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(*authorization_revision))
            {
                return Ok(None);
            }
            let Some((uuid, binding)) = crate::source::table::identity::resolve(
                &mut selected,
                name,
                incarnation,
                principal,
            )?
            else {
                return Ok(None);
            };
            if *catalog_revision != binding.catalog_revision || selected.exhausted {
                return Ok(None);
            }
            return Ok(Some(QualityRead {
                scope: QualityScope {
                    target: QualityTarget {
                        tenant: name.tenant.clone(),
                        catalog: name.catalog.clone(),
                        catalog_incarnation: incarnation.clone(),
                        schema: name.schema.clone(),
                        table: name.table.clone(),
                        table_uuid: uuid,
                    },
                    principal: principal.clone(),
                    catalog_revision: *catalog_revision,
                    authorization_revision: *authorization_revision,
                },
                rows: Vec::new(),
                next_name: None,
                rule_revision: 0,
                valid_through,
            }));
        }
    };
    let Some((valid_through, table)) = authorized(&mut selected, target, scope, transport, now)?
    else {
        return Ok(None);
    };
    page(&mut selected, scope, &table, query, valid_through)
}

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    scope: &QualityScope,
    transport: &SourceTransportActor,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, VerifiedTableRoot)>> {
    if scope.validate().is_err() {
        return Ok(None);
    }
    let Some(valid_through) = selected_reader_deadline(selected, target, transport, now)? else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(scope.authorization_revision))
    {
        return Ok(None);
    }
    let Some(table) = binding(selected, &scope.target, &scope.principal, false)? else {
        return Ok(None);
    };
    if scope.catalog_revision != table.catalog_revision {
        return Ok(None);
    }
    Ok(Some((valid_through, table)))
}

impl Selected<'_, '_> {
    /// A signed RUN may neither omit a rule nor add another owner's rule. Reuse
    /// the same ordered, bounded view as SHOW, including its index cross-checks.
    pub(in crate::source) fn matches_quality_batch(
        &mut self,
        request: &QualityResultRequest,
        table: &VerifiedTableRoot,
        now: InstantValue,
    ) -> io::Result<bool> {
        let scope = QualityScope {
            target: request.target.clone(),
            principal: request.principal.clone(),
            authorization_revision: request.authorization_revision,
            catalog_revision: table.catalog_revision,
        };
        let query = QualityPageQuery {
            exact_name: None,
            after_name: None,
            expected_rule_revision: None,
            limit: MAX_RULE_PAGE,
        };
        let Some(rows) = page(self, &scope, table, &query, now)? else {
            return Ok(false);
        };
        if rows.rule_revision != request.rule_revision
            || rows.next_name.is_some()
            || rows.rows.len() != request.rule_ids.len()
            || rows.rows.iter().any(|r| r.created_at > now)
        {
            return Ok(false);
        }
        let mut ids: Vec<_> = rows.rows.iter().map(|r| r.owner.rule_id).collect();
        ids.sort_unstable();
        Ok(ids == request.rule_ids && !self.exhausted)
    }
}

fn page(
    selected: &mut Selected<'_, '_>,
    scope: &QualityScope,
    table: &VerifiedTableRoot,
    query: &QualityPageQuery,
    valid_through: InstantValue,
) -> io::Result<Option<QualityRead>> {
    let t = &scope.target;
    let rule_revision = selected.quality_revision(t)?;
    if selected.exhausted
        || query
            .expected_rule_revision
            .is_some_and(|r| r != rule_revision)
    {
        return Ok(None);
    }
    let prefix = quality_owned_prefix(
        selected.generation,
        &t.tenant,
        t.table_uuid,
        &scope.principal,
    )
    .map_err(err)?;
    if let Some(name) = &query.exact_name {
        let mut key = prefix;
        key.extend(name.as_bytes());
        let rows = match selected.table_cell(key)? {
            None if selected.exhausted => return Ok(None),
            None => Vec::new(),
            Some((_, QualityCell::Name(index))) => {
                let Some(rule) = checked(selected, scope, table, rule_revision, &index)? else {
                    return Ok(None);
                };
                vec![*rule]
            }
            Some(_) => return Err(err("unexpected exact quality name record")),
        };
        return Ok(Some(QualityRead {
            scope: scope.clone(),
            rule_revision,
            rows,
            next_name: None,
            valid_through,
        }));
    }
    let mut after = None;
    if let Some(name) = &query.after_name {
        let mut key = prefix.clone();
        key.extend(name.as_bytes());
        let Some((_, QualityCell::Name(index))) = selected.table_cell(key.clone())? else {
            return Ok(None);
        };
        if checked(selected, scope, table, rule_revision, &index)?.is_none() {
            return Ok(None);
        }
        after = Some(key);
    }
    let mut rows = Vec::new();
    let mut incomplete = false;
    let limit = query.limit as usize;
    let complete = selected.table_range_after::<QualityCell>(
        &prefix,
        after.as_deref(),
        limit,
        |selected, page| {
            for (_, cell) in page.rows {
                let QualityCell::Name(index) = cell else {
                    return Err(err("unexpected quality name record"));
                };
                let Some(rule) = checked(selected, scope, table, rule_revision, &index)? else {
                    incomplete = true;
                    return Ok(());
                };
                rows.push(*rule);
            }
            Ok(())
        },
    )?;
    if incomplete || selected.exhausted || !complete && rows.len() != limit {
        return Ok(None);
    }
    let next_name = if complete {
        None
    } else {
        rows.last().map(|rule| rule.definition.name.clone())
    };
    Ok(Some(QualityRead {
        scope: scope.clone(),
        rule_revision,
        rows,
        next_name,
        valid_through,
    }))
}

fn checked(
    selected: &mut Selected<'_, '_>,
    scope: &QualityScope,
    table: &VerifiedTableRoot,
    revision: u64,
    index: &QualityName,
) -> io::Result<Option<Box<QualityRule>>> {
    let Some(rule) = selected.quality_rule(index.rule_id)? else {
        if selected.exhausted {
            return Ok(None);
        }
        return Err(err("quality name lost its rule"));
    };
    if index.rule_id > revision
        || !rule.owner.matches(&scope.target)
        || rule.owner.catalog_revision > table.catalog_revision
        || rule.owner.root_sha256 != table.root_sha256
        || rule.principal != scope.principal
        || rule.definition.name != index.name
        || index.principal.as_deref() != Some(&scope.principal)
    {
        return Err(err(
            "selected quality rule differs from current table or owner",
        ));
    }
    Ok(Some(rule))
}

#[cfg(test)]
mod tests;

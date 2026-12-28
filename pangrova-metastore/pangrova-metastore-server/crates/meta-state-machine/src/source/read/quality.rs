// SPDX-License-Identifier: Apache-2.0
//! SHOW and RUN never disclose a peer's definitions. Scan only the issuer's index,
//! pin the current ACL and table, and reject an expired or detached continuation.
use super::*;
use crate::source::quality::{binding, VerifiedTableRoot};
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
    scope: &QualityScope,
    query: &QualityPageQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<QualityRead>> {
    if scope.validate().is_err() || query.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(scope.authorization_revision))
    {
        return Ok(None);
    }
    let Some(table) = binding(&mut selected, &scope.target, &scope.principal, false)? else {
        return Ok(None);
    };
    if scope.catalog_revision != table.catalog_revision {
        return Ok(None);
    }
    page(&mut selected, scope, &table, query, valid_through)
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

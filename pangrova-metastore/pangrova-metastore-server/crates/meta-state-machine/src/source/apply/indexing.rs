// SPDX-License-Identifier: Apache-2.0
//! Index names are unique among live declarations for a stable physical table.
pub(in crate::source) mod native;
use super::*;
use crate::source::table::identity;
use meta_protocol::{
    command::InstantValue,
    source::indexing::{self, Directory, Entry, Intent, MAX_ENTRIES},
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    i: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, [u8; 32])>> {
    let query = i.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.principal != i.principal
        || subject.tenant != i.target.tenant
        || subject.query_operation_id != query
        || i.statement_sha256().ok() != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(auth) = statement::authorize(
        selected,
        &i.owner,
        i.acceptance_sha256,
        subject,
        i.authorization_revision,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some(table) = identity::binding(selected, &i.target, &i.principal, true)? else {
        return Ok(None);
    };
    if let Some(def) = &i.definition {
        let request = meta_protocol::managed::iceberg::IcebergInputRequest {
            tenant: i.target.tenant.clone(),
            principal: i.principal.clone(),
            authorization_revision: i.authorization_revision,
            catalog: i.target.catalog.clone(),
            catalog_incarnation: i.target.catalog_incarnation.clone(),
            catalog_revision: i.catalog_revision,
            schema: i.target.schema.clone(),
            table: i.target.table.clone(),
            table_uuid: Some(i.target.table_uuid),
            snapshot: Some(def.snapshot.clone()),
            purpose: meta_protocol::managed::iceberg::IcebergReadPurpose::Select,
        };
        if request.validate().is_err() {
            return Ok(None);
        }
        let Some(input) = crate::source::read::select_iceberg_input(
            selected,
            &request,
            now,
            auth.expires_at.unwrap_or(now),
            false,
        )?
        else {
            return Ok(None);
        };
        if matches!(def.kind, 2|11) {
            // A Native declaration is executable only when the original SQL includes its complete job.
            let Some(l)=&i.native else{return Ok(None);};
            if l.protected_until<=now || input.policy.members.is_empty()
                || input.policy.roster_sha256().map_err(err)?!=l.roster
                || input.policy.columns.is_empty() || input.policy.columns.iter().any(|c| !c.readable || c.mask.is_some())
                || !matches!(input.provenance,meta_protocol::managed::iceberg::IcebergInputProvenance::SignedMetadata) {return Ok(None);}
        }
        if input.table.column_tags.requires_mask()
            || input.policy.row_filter.is_some()
            || def.columns.iter().any(|name| {
                !input
                    .policy
                    .columns
                    .iter()
                    .any(|c| c.name == *name && c.readable && c.mask.is_none())
            })
        {
            return Ok(None);
        }
    }
    Ok(
        (!selected.exhausted && table.catalog_revision == i.catalog_revision)
            .then_some((auth, table.root_sha256)),
    )
}

fn transition(
    mut current: Directory,
    i: &Intent,
    now: InstantValue,
    revision: u64,
) -> Result<Directory, SourceAuthorityRejection> {
    use SourceAuthorityRejection::{Capacity, ClockRegression, Conflict};
    if i.expected_revision != current.revision || revision <= current.revision {
        return Err(Conflict);
    }
    let pos = current
        .rows
        .binary_search_by_key(&i.index_id, |row| row.identity.index_id);
    match (pos, &i.definition) {
        (Err(offset), Some(def)) if i.generation == 0 => {
            if current
                .rows
                .iter()
                .any(|row| !row.identity.dropped && row.definition.name == def.name)
            {
                return Err(Conflict);
            }
            if current.rows.len() >= MAX_ENTRIES {
                return Err(Capacity);
            }
            current.rows.insert(
                offset,
                Entry {
                    identity: i.outcome(),
                    definition: def.clone(),
                    principal: i.principal.clone(),
                    created: now,
                    updated: now,
                },
            );
        }
        (Ok(offset), action) => {
            let row = &mut current.rows[offset];
            if row.identity.dropped {
                return Err(Conflict);
            }
            if row.updated > now {
                return Err(ClockRegression);
            }
            if let Some(def) = action {
                if row.definition.name != def.name
                    || row.definition.kind != def.kind
                    || row.definition.columns != def.columns
                    || row.definition.properties != def.properties
                    || row.identity.generation.checked_add(1) != Some(i.generation)
                {
                    return Err(Conflict);
                }
                row.definition = def.clone();
                row.principal = i.principal.clone();
            } else if row.identity.generation != i.generation {
                return Err(Conflict);
            }
            row.updated = now;
            row.identity = i.outcome();
        }
        _ => return Err(Conflict),
    }
    current.revision = revision;
    current.target = i.target.clone();
    Ok(current)
}

impl Transition<'_> {
    pub(super) fn index_mutation(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, root)) = authorize(selected, i, &cmd.route, cmd.observed_at, self.provider)?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let key = indexing::key(selected.generation, &i.target).map_err(err)?;
        let current = match selected.source(key.clone())? {
            None => Directory {
                target: i.target.clone(),
                root_sha256: root,
                revision: 0,
                rows: vec![],
            },
            Some(SourceCell::Index(row)) if row.root_sha256 == root => *row,
            Some(SourceCell::Index(_)) => return Err(PlanError::Denied),
            _ => return Err(err("index directory key mismatch").into()),
        };
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let revision = self.applied.index;
        let next =
            transition(current, i, cmd.observed_at, revision).map_err(PlanError::Rejected)?;
        let retirement = if i.definition.is_none() && next.rows.iter().any(|row|
            row.identity==i.outcome() && matches!(row.definition.kind,2|11)) {
            native::drop_work(selected,i,&next,revision,cmd.observed_at)?
        }else{Vec::new()};
        let value = SourceCell::Index(Box::new(next))
            .encode(revision)
            .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
        let mut changes = vec![Change::Put(key, value)];
        changes.extend(retirement);
        if i.native.is_some(){changes.extend(native::create(selected,i,root,revision)?);}
        if let Some(build) = indexing::build::Build::issued(i, root) {
            let key = build.id.key(selected.generation).map_err(err)?;
            if selected.source(key.clone())?.is_some() {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
            }
            if selected.exhausted {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
            }
            let value = SourceCell::IndexBuild(Box::new(build)).encode(revision)
                .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
            changes.push(Change::Put(key, value));
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::Index(i.outcome()),
            },
        })
    }
}

#[cfg(test)]
mod tests;

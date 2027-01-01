// SPDX-License-Identifier: Apache-2.0
//! Exact, same-view logical name and original UUID. A move changes neither
//! the immutable declaration nor the revision of the selected publication.
use super::*;
use meta_protocol::source::{
    acl::{CurrentAcl, TableIdentity},
    lance::binding::{current_key, Current, Name as Target},
};

pub(in crate::source) fn allowed_after_reuse(
    acl: &CurrentAcl<'_>,
    table: &TableIdentity,
    principal: &str,
    privileges: &[&str],
) -> bool {
    let Ok(grants) = acl.scope_privileges(principal, &table.tenant) else {
        return false;
    };
    !privileges.is_empty()
        && privileges.iter().all(|right| {
            grants
                .require(&table.catalog, Some(&table.schema), None, right)
                .is_ok()
        })
}

impl Selected<'_, '_> {
    fn vacated(&mut self, table: &TableIdentity) -> io::Result<bool> {
        let key = lance::binding::vacated_key(self.generation, table).map_err(err)?;
        match self.source(key)? {
            Some(SourceCell::LanceDeclaration(row)) if matches!(row.as_ref(), Slot::Vacated(name) if name.table == *table) => {
                Ok(true)
            }
            None => Ok(false),
            _ => Err(err("invalid or incomplete Lance name history")),
        }
    }

    /// This is an additional restriction on grants bound only by name.
    /// Do not replace the caller's exact ACL, policy or UUID checks.
    pub(in crate::source) fn lance_scope(
        &mut self,
        acl: &CurrentAcl<'_>,
        table: &TableIdentity,
        principal: &str,
        privileges: &[&str],
    ) -> io::Result<bool> {
        let reused = self.vacated(table)?;
        Ok(!self.exhausted && (!reused || allowed_after_reuse(acl, table, principal, privileges)))
    }
}

pub(in crate::source) fn bound(
    selected: &mut Selected<'_, '_>,
    name: &Target,
    revision: u64,
) -> io::Result<Current> {
    let key = current_key(selected.generation, name.uuid).map_err(err)?;
    let Some((at, SourceCell::LanceDeclaration(cell))) = selected.table_cell::<SourceCell>(key)?
    else {
        return Err(err("missing reverse Lance name"));
    };
    let Slot::Bound(current) = *cell else {
        return Err(err("invalid reverse Lance name"));
    };
    if current.name != *name
        || at != revision.max(current.published)
        || current.published == revision
    {
        return Err(err("Lance name and reverse identity differ"));
    }
    Ok(*current)
}

pub(in crate::source) struct SelectedHead {
    pub current: Current,
    pub revision: Option<u64>,
}

impl SelectedHead {
    pub(in crate::source) fn logical_source(&self) -> published::SourceIdentity {
        let mut source = self.current.head.source.clone();
        source.table.clone_from(&self.current.name.table);
        source
    }

    /// The name must have existed before the original admission, including
    /// after a move back. Later task registrations cannot refresh this cut.
    pub(in crate::source) fn admitted_writer(
        &self,
        s: &mut Selected<'_, '_>,
        execution: &str,
        principal: &str,
    ) -> io::Result<bool> {
        let Some(bound_at) = self.revision else {
            return Ok(true);
        };
        let Some((frozen, grant)) = s.admission_record(execution.as_bytes())? else {
            return Ok(false);
        };
        // Compare the ACL row's applied index with the original SQL admission,
        // never its logical policy number. A revoke/regrant must not revive
        // a pending write just because the current privileges look identical.
        let Some((authorized_at, AclCell::AuthorizationRevision(_))) =
            s.acl_record(AclIdentity::AuthorizationRevision)?
        else {
            return Ok(false);
        };
        let name = &self.current.name;
        if authorized_at >= frozen
            || !self.current.head.source.dataset_uri.starts_with("s3://")
            || bound_at >= frozen
            || grant.owner.tenant != name.table.tenant
            || grant.owner.principal != principal
            || !matches!(
                grant.origin,
                meta_protocol::source::query::QueryOrigin::Ordinary
                    | meta_protocol::source::query::QueryOrigin::Session { .. }
            )
        {
            return Ok(false);
        }
        if let Some(child) =
            meta_protocol::source::file::import::possible_child(s.generation, execution)
                .map_err(err)?
        {
            if s.source(child)?.is_some() {
                return Ok(false);
            }
        }
        if s.subject(execution.as_bytes())?
            .is_some_and(|subject| subject.file_plan().is_some())
        {
            return Ok(false);
        }
        let Some(owned) = load_acl(s, &name.table.tenant, principal)? else {
            return Ok(false);
        };
        let refs = owned.refs();
        let acl = owned.view(&refs);
        Ok(
            allowed_after_reuse(&acl, &name.table, principal, &["SELECT", "ALTER", "INSERT"])
                && acl.require_insert(principal, &name.table).is_ok()
                && !s.exhausted,
        )
    }

    pub(super) fn declaration(&self, d: &lance::Declaration) -> io::Result<[u8; 32]> {
        match self.revision {
            Some(at) => self
                .current
                .commitment(d.declaration_sha256, at)
                .map_err(err),
            None => Ok(d.declaration_sha256),
        }
    }

    pub(super) fn change(
        self,
        selected: &mut Selected<'_, '_>,
        d: &lance::Declaration,
        created: u64,
        action: &Action,
        applied: u64,
    ) -> Result<Vec<Change>, PlanError> {
        let g = selected.generation;
        let Current {
            name,
            published,
            head,
        } = self.current;
        let old = name.key(g).map_err(err)?;
        if applied <= self.revision.unwrap_or(0).max(published)
            || created > published
            || d.event_table()
        {
            return Err(conflict());
        }
        let digest = if head.version == 0 {
            let root = Slot::Physical(d.source.clone());
            let coverage = lance::retention::Coverage::at_creation(d, created).map_err(err)?;
            if published != created
                || head != d.initial()
                || selected.table_cell::<SourceCell>(root.key(g).map_err(err)?)?
                    != Some((created, SourceCell::LanceDeclaration(Box::new(root))))
                || selected.table_cell::<SourceCell>(coverage.key(g).map_err(err)?)?
                    != Some((created, SourceCell::BlobRetentionCoverage(coverage)))
            {
                return Err(conflict());
            }
            None
        } else {
            Some(published_digest(selected, d, created, &head, published)?.ok_or_else(conflict)?)
        };
        // A published Dataset original is resolved by name and exact physical ID. Rebinding
        // that name while it is held would strand a reader. Check under this same write cut.
        if head.version != 0 {
            let t = &name.table;
            let source = format!("{}.{}.{}", t.catalog, t.schema, t.table);
            let prefix = meta_protocol::source::training::lance_owner_prefix(
                g, &t.tenant, &source, &head.source.table_id,
            ).map_err(err)?;
            let mut held = false;
            let complete = selected.table_range_after::<SourceCell>(&prefix, None, 1, |_, page| {
                held = !page.rows.is_empty();
                Ok(())
            })?;
            // An incomplete empty page is not proof that no holder exists.
            if selected.exhausted || (!held && !complete) {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
            }
            if held {
                return Err(conflict());
            }
        }
        let mut changes = vec![Change::Delete(old)];
        let put = |slot: Slot| -> io::Result<Change> {
            let cell = SourceCell::LanceDeclaration(Box::new(slot));
            Ok(Change::Put(
                cell.key(g).map_err(err)?,
                cell.encode(applied).map_err(err)?,
            ))
        };
        if !selected.vacated(&name.table)? {
            changes.push(put(Slot::Vacated(Box::new(name.clone())))?);
        }
        match action {
            Action::Rename {
                version,
                head: expected,
                schema,
                target,
                ..
            } => {
                if head.version != *version
                    || *expected != digest
                    || schema != &name.table.schema
                    || target == &name.table.table
                {
                    return Err(conflict());
                }
                let mut next = name.clone();
                next.table.table.clone_from(target);
                if selected.source(next.key(g).map_err(err)?)?.is_some()
                    || selected
                        .acl(AclIdentity::LanceProtectedRead(
                            name.table.clone(),
                            name.incarnation.clone(),
                        ))?
                        .is_some()
                    || selected
                        .acl(AclIdentity::LanceProtectedRead(
                            next.table.clone(),
                            next.incarnation.clone(),
                        ))?
                        .is_some()
                {
                    return Err(conflict());
                }
                changes.push(put(Slot::Name(Box::new(next.clone())))?);
                changes.push(put(Slot::Bound(Box::new(Current {
                    name: next,
                    published,
                    head,
                })))?);
            }
            Action::DropPublished {
                version,
                head: expected,
                ..
            } if *version == head.version && Some(*expected) == digest => {
                changes.push(put(Slot::RetiredPublished {
                    original: d.clone(),
                    created,
                    published,
                    head: Box::new(head),
                })?);
            }
            Action::DropEmpty { .. } if digest.is_none() => {
                // Empty retirement keeps the three original reservations aligned.
                let original = lance_declaration::Initial::new(d, created)?;
                use crate::source::table::LogicalRow;
                changes.extend(
                    original
                        .retired()
                        .records()
                        .into_iter()
                        .map(|cell| {
                            Ok::<_, io::Error>(Change::Put(
                                cell.key(g).map_err(err)?,
                                cell.encode(applied).map_err(err)?,
                            ))
                        })
                        .collect::<io::Result<Vec<_>>>()?,
                );
            }
            _ => return Err(conflict()),
        }
        if let Some(bound_at) = self.revision {
            let previous = Slot::PreviousName {
                name: Box::new(name.clone()),
                bound_at,
            };
            if selected.source(previous.key(g).map_err(err)?)?.is_some() {
                return Err(conflict());
            }
            changes.push(put(previous)?);
            if !matches!(action, Action::Rename { .. }) {
                changes.push(put(Slot::RetiredName {
                    name: Box::new(name),
                    bound_at,
                })?);
            }
        }
        if selected.exhausted {
            return Err(conflict());
        }
        Ok(changes)
    }
}

pub(in crate::source) fn select(
    s: &mut Selected<'_, '_>,
    table: &TableIdentity,
    incarnation: &str,
) -> io::Result<Option<SelectedHead>> {
    let g = s.generation;
    let key = published::source_head_identity_key(g, table, incarnation).map_err(err)?;
    let Some((at, row)) = s.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let (current, revision) = match row {
        SourceCell::Head(head)
            if head.source.table == *table && head.source.deployment_incarnation == incarnation =>
        {
            let uuid = head.source.table_uuid().map_err(err)?;
            if s.source(current_key(g, uuid).map_err(err)?)?.is_some() {
                return Err(err("duplicate active Lance identity"));
            }
            let name = Target {
                table: table.clone(),
                incarnation: incarnation.into(),
                uuid,
            };
            (
                Current {
                    name,
                    published: at,
                    head,
                },
                None,
            )
        }
        SourceCell::LanceDeclaration(slot) => {
            let Slot::Name(name) = *slot else {
                return Err(err("invalid Lance name binding"));
            };
            if name.table != *table || name.incarnation != incarnation {
                return Err(err("Lance lookup returned a foreign identity"));
            }
            (bound(s, &name, at)?, Some(at))
        }
        _ => return Ok(None),
    };
    Ok((!s.exhausted).then_some(SelectedHead { current, revision }))
}

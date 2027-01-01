// SPDX-License-Identifier: Apache-2.0
//! One original writer, one selected head, and all owners on that tenant's table.
//! The read is never a publication permit. A partial roster cannot pass a gate.
use super::*;

pub fn read_write_quality_rules(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &WriteQualityQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<QualityRead>> {
    let owner = &query.owner;
    if transport.certificate_sha256 != owner.coordinator_certificate_sha256
        || transport.enrollment_revision != owner.coordinator_enrollment_revision
    {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(ready) = selected_reader_deadline(&mut selected, target, transport, now)? else {
        return Ok(None);
    };
    let Some(mut roster) = selected.write_quality_rules(target, query, now, provider)? else {
        return Ok(None);
    };
    roster.valid_through = roster.valid_through.min(ready);
    Ok(Some(roster))
}

impl Selected<'_, '_> {
    pub(in crate::source) fn paimon_initial_roster(
        &mut self,
        scope: &QualityScope,
        schema_revision: u64,
        now: InstantValue,
        valid_through: InstantValue,
        issuer: Option<(&WriteQualityQuery, &MetaScopeRoute)>,
    ) -> io::Result<Option<QualityRead>> {
        if self.exhausted || valid_through <= now {
            return Ok(None);
        }
        let t = &scope.target;
        use crate::source::table::declaration::append_parent;
        let row = match issuer {
            Some((query, route)) => crate::source::apply::paimon_mutation::writer(self,query,route,now)?.map(|(row,_)|row),
            None => append_parent(self, &t.tenant, &scope.principal, &t.catalog, &t.catalog_incarnation,
                scope.catalog_revision, &t.schema, &t.table)?,
        };
        let Some(row) = row else { return Ok(None); };
        if row.declaration.uuid != t.table_uuid
            || row.head_revision() != schema_revision
            || row.authorization_revision != scope.authorization_revision
            || !self.has_no_quality_rules(&t.tenant, t.table_uuid)?
        {
            return Ok(None);
        }
        // Never discard a rule owned by another actor or infer an empty
        // history from an empty active roster.
        let rule_revision = self.quality_revision(t)?;
        Ok((!self.exhausted).then(|| QualityRead {
            scope: scope.clone(),
            rule_revision,
            rows: Vec::new(),
            next_name: None,
            valid_through,
        }))
    }

    pub(in crate::source) fn write_quality_rules(
        &mut self,
        target: &MetaScopeRoute,
        query: &WriteQualityQuery,
        now: InstantValue,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<Option<QualityRead>> {
        let owner = &query.owner;
        if query.statement_sha256().is_err() {
            return Ok(None);
        }
        use crate::source::apply::stage_import::{self, Writer};
        if let Writer::Child(until) = stage_import::writer(self, target, query, now, provider)? {
            let Some(until) = until else { return Ok(None) };
            let scope = &query.scope;
            let t = &scope.target;
            if !self.has_no_quality_rules(&t.tenant, t.table_uuid)? {
                return Ok(None);
            }
            let rule_revision = self.quality_revision(t)?;
            return Ok((!self.exhausted && until > now).then(|| QualityRead {
                scope: scope.clone(),
                rule_revision,
                rows: Vec::new(),
                next_name: None,
                valid_through: until,
            }));
        }
        if query.scope.target.schema == meta_protocol::source::materialization::CANDIDATE_SCHEMA {
            let scope = &query.scope;
            let Some(until) =
                crate::source::apply::refresh::writer_deadline(self, query, target, now, provider)?
            else {
                return Ok(None);
            };
            let Some(table) = binding(self, &scope.target, &scope.principal, true)? else {
                return Ok(None);
            };
            if table.catalog_revision != scope.catalog_revision || table.lance.is_some() || table.paimon.is_some() {
                return Ok(None);
            }
            return Ok(select_roster(self, scope, &table, now, until)?
                .filter(|roster| roster.rows.is_empty() && !self.exhausted));
        }
        let scope = &query.scope;
        let expires = if let Some(subject) = self.subject(owner.execution_id.as_bytes())? {
            if subject.tenant != scope.target.tenant
                || subject.principal != scope.principal
            {
                return Ok(None);
            }
            let Some(until) = statement::authorize_writer(
                self,
                query,
                subject,
                target,
                now,
                provider,
            )?
            .and_then(|auth| auth.expires_at) else {
                return Ok(None);
            };
            until
        } else {
            let Some(until) = self.cdc_writer_deadline(query, target, now)? else {
                return Ok(None);
            };
            until
        };
        let t = &scope.target;
        let Some(table) = binding(self, t, &scope.principal, true)? else {
            // Unpublished Paimon declarations have no native head. They are not
            // exposed as active tables by the general read or rule bindings.
            return self.paimon_initial_roster(scope, query.expected_head_revision, now, expires, Some((query, target)));
        };
        if scope.catalog_revision != table.catalog_revision {
            return Ok(None);
        }
        let revision = if let Some(source) = &table.lance {
            let name = meta_protocol::source::acl::TableIdentity {
                tenant: t.tenant.clone(), catalog: t.catalog.clone(), schema: t.schema.clone(), table: t.table.clone(),
            };
            let key = published::source_head_identity_key(
                self.generation, &name, &source.deployment_incarnation,
            ).map_err(err)?;
            match self.source(key)? {
                Some(SourceCell::Head(head)) if head.source == **source => head.head_revision,
                Some(SourceCell::EventHead(head)) if head.source == **source
                    && self.cdc_writer_deadline(query, target, now)?.is_some() => head.version(),
                Some(SourceCell::LanceDeclaration(_)) => {
                    let Some(binding) = crate::source::apply::lance_namespace::binding::select(
                        self, &name, &t.catalog_incarnation,
                    )? else {return Ok(None)};
                    if binding.current.head.source != **source || binding.revision.is_none()
                        || !binding.admitted_writer(self, &owner.execution_id, &scope.principal)?
                    {
                        return Ok(None);
                    }
                    binding.current.head.head_revision
                }
                _ => return Ok(None),
            }
        } else if let Some(parent) = &table.paimon {
            parent.head_revision()
        } else {
            let Some(head) = iceberg::identity::resolve(
                self,
                &t.tenant,
                &t.catalog,
                &t.catalog_incarnation,
                table.catalog_revision,
                &t.schema,
                &t.table,
                Some(t.table_uuid),
            )?
            else {
                return Ok(None);
            };
            head.head_revision
        };
        if revision != query.expected_head_revision {
            return Ok(None);
        }
        let Some(page) = select_roster(self, scope, &table, now, expires)? else {
            return Ok(None);
        };
        // Never drop a rule on a missing grant. A revoked owner blocks publication.
        let mut principals = std::collections::BTreeSet::new();
        for row in &page.rows {
            if principals.insert(&row.principal)
                && binding(self, t, &row.principal, false)?.is_none()
            {
                return Ok(None);
            }
        }
        Ok((!self.exhausted).then_some(page))
    }
}
pub(super) fn select_roster(
    selected: &mut Selected<'_, '_>,
    scope: &QualityScope,
    table: &VerifiedTableRoot,
    now: InstantValue,
    valid_through: InstantValue,
) -> io::Result<Option<QualityRead>> {
    let target = &scope.target;
    let rule_revision = selected.quality_revision(target)?;
    if selected.exhausted || valid_through <= now {
        return Ok(None);
    }
    let prefix = quality_table_prefix(selected.generation, &target.tenant, target.table_uuid)
        .map_err(err)?;
    let mut rows = Vec::new();
    let mut invalid = false;
    let complete = selected.table_range_after::<QualityCell>(
        &prefix,
        None,
        MAX_RULE_PAGE as usize,
        |selected, page| {
            for (revision, cell) in page.rows {
                let QualityCell::Name(index) = cell else {
                    return Err(err("unexpected quality table index"));
                };
                let Some(rule) = selected.quality_rule(index.rule_id)? else {
                    invalid = true;
                    return Ok(());
                };
                if revision != index.rule_id
                    || index.principal.is_some()
                    || index.tenant != target.tenant
                    || index.table_uuid != target.table_uuid
                    || index.name != rule.definition.name
                    || rule.owner.rule_id != index.rule_id
                    || rule.owner.rule_id > rule_revision
                    || !rule.owner.matches(target)
                    || rule.owner.catalog_revision > table.catalog_revision
                    || rule.owner.root_sha256 != table.root_sha256
                {
                    return Err(err(
                        "quality write gate index differs from the pinned table",
                    ));
                }
                if rule.created_at > now {
                    invalid = true;
                    return Ok(());
                }
                rows.push(*rule);
            }
            Ok(())
        },
    )?;
    if !complete || invalid || selected.exhausted {
        return Ok(None);
    }
    Ok(Some(QualityRead {
        scope: scope.clone(),
        rule_revision,
        rows,
        next_name: None,
        valid_through,
    }))
}

impl Selected<'_, '_> {
    pub(in crate::source) fn write_result_roster(
        &mut self,
        route: &MetaScopeRoute,
        request: &QualityResultRequest,
        now: InstantValue,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<Option<QualityRead>> {
        let Some(gate) = &request.write_gate else {
            return Ok(None);
        };
        let Some(subject) = self.subject(request.owner.execution_id.as_bytes())? else {
            return Ok(None);
        };
        if request.scheduled_issuer.is_some()
            || gate.issuer_certificate_sha256 != subject.issuer_certificate_sha256
            || gate.issuer_enrollment_revision != subject.issuer_enrollment_revision
            || gate.measurements.len() != request.rule_ids.len()
        {
            return Ok(None);
        }
        let Some(mut roster) =
            self.write_quality_rules(route, &gate.selection(request), now, provider)?
        else {
            return Ok(None);
        };
        roster.rows.sort_unstable_by_key(|r| r.owner.rule_id);
        let valid = roster.rule_revision == request.rule_revision
            && !roster.rows.is_empty()
            && roster
                .rows
                .iter()
                .map(|r| r.owner.rule_id)
                .eq(request.rule_ids.iter().copied());
        if !valid { return Ok(None); }
        if roster.rows.iter().any(|row|row.owner.paimon.is_some())
            && !crate::source::apply::paimon_quality_reader::result_holds(self,request,now)? {
            return Ok(None);
        }
        if roster.rows.iter().any(|row|row.owner.lance.is_some())
            && !crate::source::apply::lance_quality_reader::result_holds(self,request,now)? {return Ok(None);}
        Ok(Some(roster))
    }

    pub(in crate::source) fn permits_quality_commit(
        &mut self,
        route: &MetaScopeRoute,
        query: &WriteQualityQuery,
        rule_revision: u64,
        proof: Option<&WriteQualityProof>,
        now: InstantValue,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<bool> {
        let Some(proof) = proof else {
            return Ok(self
                .write_quality_rules(route, query, now, provider)?
                .is_some_and(|p| p.rows.is_empty() && p.rule_revision == rule_revision));
        };
        let Some(event) = self.quality_event_at(&proof.event_sha256)? else {
            return Ok(false);
        };
        let request = &event.request;
        let Some(gate) = &request.write_gate else {
            return Ok(false);
        };
        if event.event_sha256 != proof.event_sha256
            || request.rule_revision != rule_revision
            || gate.selection(request) != *query
            || event.draft.target.content_sha256 != proof.content_sha256
            || event.draft.source_sha256 != proof.source_sha256
            || event
                .committed
                .is_none_or(|(cut, at)| cut.index != proof.applied_revision || at > now)
        {
            return Ok(false);
        }
        let Some(roster) = self.write_result_roster(route, request, now, provider)? else {
            return Ok(false);
        };
        Ok(roster
            .rows
            .iter()
            .zip(&gate.measurements)
            .all(|(rule, row)| {
                row.failed_rows == 0 || rule.definition.severity != QualitySeverity::Error
            }))
    }
}

impl Selected<'_, '_> {
    /// A Lance append without a matching measurement cannot cross an active rule.
    /// Inspect the tenant-wide name index at the publication cut, even for a different writer.
    pub(in crate::source) fn lance_rules_absent(
        &mut self,
        source: &published::SourceIdentity,
    ) -> io::Result<bool> {
        let id = source.table_uuid().map_err(err)?;
        let prefix =
            quality_table_prefix(self.generation, &source.table.tenant, id).map_err(err)?;
        let mut empty = true;
        let complete = self.table_range_after::<QualityCell>(&prefix, None, 1, |_, page| {
            empty &= page.rows.is_empty();
            Ok(())
        })?;
        Ok(empty && complete && !self.exhausted)
    }
}

impl Selected<'_, '_> {
    fn cdc_writer_deadline(
        &mut self,
        query: &WriteQualityQuery,
        route: &MetaScopeRoute,
        now: InstantValue,
    ) -> io::Result<Option<InstantValue>> {
        let scope = &query.scope;
        let t = &scope.target;
        let Some(window) = crate::source::journal::cdc::active(
            self,
            &query.owner.execution_id,
            &t.tenant,
            &scope.principal,
            now,
            Some(query),
        )?
        else {
            return Ok(None);
        };
        let Some(owner) = self.ddl_owner_purpose(
            &query.owner,
            route,
            now,
            CoordinatorPurpose::ExistingExecutionRead,
        )?
        else {
            return Ok(None);
        };
        let table = &window.enrollment.identity.table;
        if table.tenant != t.tenant
            || table.catalog != t.catalog
            || table.schema != t.schema
            || table.table != t.table
            || self.exhausted
        {
            return Ok(None);
        }
        Ok(Some(window.until.min(owner.member_expires_at)))
    }
}

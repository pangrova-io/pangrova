// SPDX-License-Identifier: Apache-2.0
//! Recovery verifies both directions and the last table mutation. An archived table
//! root remains a valid historical witness, never an active authorization.
use super::*;
use meta_protocol::{
    managed::iceberg::{table_uuid_key, IcebergIdentity},
    source::quality::*,
};

impl SourceSnapshotContext<'_, '_> {
    fn quality_row(&mut self, key: Vec<u8>) -> io::Result<(u64, QualityCell)> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing quality record"))?;
        let SourceRelativeValue::Quality(value) = row.value else {
            return Err(err("quality record type mismatch"));
        };
        Ok((row.revision, value))
    }

    fn quality_owner(&mut self, revision: u64, owner: &QualityOwner) -> io::Result<()> {
        let g = self.generation;
        if let Some(source) = &owner.lance {
            self.catalog_revision(source)?;
            let key = source::source_head_key(g, source).map_err(err)?;
            let SourceCell::Head(head) = self.source(key)? else {
                return Err(err("missing Lance quality owner"));
            };
            if !same_source(source, &head.source)
                || head.source.table_uuid().map_err(err)? != owner.table_uuid
                || head.source.table_root_sha256().map_err(err)? != owner.root_sha256
            {
                return Err(err("Lance quality source generation or root changed"));
            }
        } else if let Some(source) = &owner.paimon {
            use meta_protocol::{managed::format::ManagedFormat, source::paimon::{PaimonCell, schema_key}};
            self.managed_identity(source, ManagedFormat::Paimon)?;
            let SourceCell::Paimon(schema) = self.source(schema_key(g, owner.table_uuid).map_err(err)?)? else {
                return Err(err("missing original Paimon quality schema witness"));
            };
            let PaimonCell::Schema(declaration, _, _) = schema.as_ref() else {
                return Err(err("invalid original Paimon quality schema witness"));
            };
            if declaration.identity() != **source
                || source.stable_identity(ManagedFormat::Paimon).map_err(err)? != owner.root_sha256
            {
                return Err(err("Paimon quality owner differs from original native storage identity"));
            }
        } else {
            self.iceberg_catalog(
                owner.rule_id,
                &owner.tenant,
                &owner.catalog,
                &owner.catalog_incarnation,
                owner.catalog_revision,
            )?;
            let SourceCell::IcebergUuid(identity) =
                self.source(table_uuid_key(g, owner.table_uuid).map_err(err)?)?
            else {
                return Err(err("missing quality rule table UUID"));
            };
            let root_key = IcebergIdentity::Retained {
                table_uuid: owner.table_uuid,
                root_sha256: owner.root_sha256,
            }
            .root_key(g)
            .map_err(err)?;
            if identity.root_key(g).map_err(err)? != root_key {
                return Err(err("quality rule belongs to a different storage root"));
            }
            if let IcebergIdentity::Current { binding, .. } = identity.as_ref() {
                if binding.catalog != owner.catalog
                    || binding.catalog_incarnation != owner.catalog_incarnation
                    || binding.tenant != owner.tenant
                {
                    return Err(err("quality rule belongs to a different deployment"));
                }
            }
        }
        let (at, QualityCell::Table(latest)) =
            self.quality_row(quality_table_key(g, &owner.tenant, owner.table_uuid).map_err(err)?)?
        else {
            return Err(err("missing rule set revision"));
        };
        if at < revision || (at == revision && latest.rule_id != owner.rule_id) {
            return Err(err("stale rule set revision"));
        }
        Ok(())
    }

    pub(super) fn check_quality(&mut self, revision: u64, cell: &QualityCell) -> io::Result<()> {
        let g = self.generation;
        match cell {
            QualityCell::Result(event) => self.check_event(revision, event)?,
            QualityCell::Execution { event_sha256, .. } => {
                let (at, QualityCell::Result(event)) =
                    self.quality_row(quality_result_key(g, event_sha256).map_err(err)?)?
                else {
                    return Err(err("missing quality result primary"));
                };
                if at != revision || event.index() != *cell {
                    return Err(err("quality execution index mismatch"));
                }
            }
            QualityCell::Rule(rule) => {
                self.quality_owner(revision, &rule.owner)?;
                if (rule.owner.lance.is_some() || rule.owner.paimon.is_some()) && rule.definition.schedule.is_some() {
                    return Err(err("unsupported non-Iceberg quality schedule"));
                }
                if rule.created_at > self.clock
                    || self
                        .optional_record(quality_retired_key(g, rule.owner.rule_id).map_err(err)?)?
                        .is_some()
                {
                    return Err(err("quality rule is retired or postdates the clock"));
                }
                for index in rule.indexes() {
                    if self.quality_row(index.key(g).map_err(err)?)? != (revision, index) {
                        return Err(err("quality rule index mismatch"));
                    }
                }
            }
            QualityCell::Name(name) => {
                let (at, QualityCell::Rule(rule)) =
                    self.quality_row(quality_rule_key(g, name.rule_id).map_err(err)?)?
                else {
                    return Err(err("quality name lost its rule"));
                };
                if at != revision || !rule.indexes().contains(cell) {
                    return Err(err("quality name points to another definition"));
                }
            }
            QualityCell::Retired(owner) => {
                self.quality_owner(revision, owner)?;
                if self
                    .optional_record(quality_rule_key(g, owner.rule_id).map_err(err)?)?
                    .is_some()
                {
                    return Err(err("retired quality rule remains active"));
                }
            }
            QualityCell::Table(latest) => {
                let key = if latest.rule_id == revision {
                    quality_rule_key(g, latest.rule_id)
                } else {
                    quality_retired_key(g, latest.rule_id)
                }
                .map_err(err)?;
                let (at, change) = self.quality_row(key)?;
                let original = match change {
                    QualityCell::Rule(rule) => rule.owner,
                    QualityCell::Retired(owner) => owner,
                    _ => return Err(err("missing last quality mutation")),
                };
                if at != revision
                    || original.table_uuid != latest.table_uuid
                    || original.tenant != latest.tenant
                {
                    return Err(err("quality cursor references a different table"));
                }
            }
        }
        Ok(())
    }
}

impl SourceSnapshotContext<'_, '_> {
    fn check_event(&mut self, revision: u64, event: &QualityEvent) -> io::Result<()> {
        use meta_protocol::source::{
            policy::{source_scope_policy_key, SourceScopePolicy},
            subject::source_subject_key,
        };
        event.require_at(self.applied_log).map_err(err)?;
        let g = self.generation;
        let index = event.index();
        if self.quality_row(index.key(g).map_err(err)?)? != (revision, index)
            || event.committed.is_some_and(|(_, t)| t > self.clock)
        {
            return Err(err("quality event index or clock mismatch"));
        }
        let request = &event.request;
        let owner = &request.owner;
        let draft = &event.draft;
        let (at, policy) =
            SourceScopePolicy::decode(&self.raw(&source_scope_policy_key(g).map_err(err)?)?)
                .map_err(err)?;
        draft
            .require_policy(request, &policy.frame_provider)
            .map_err(err)?;
        if at >= event.reserved_at.index {
            return Err(err("quality result predates policy"));
        }
        if let Some((cert, rev)) = request.scheduled_issuer {
            self.historical_actor(
                RootActorRole::AuthenticationIssuer,
                cert,
                rev,
                event.reserved_at,
            )?;
            let key = meta_protocol::source::query::admission_key(g, owner.execution_id.as_bytes())
                .map_err(err)?;
            let row = self
                .optional_record(key)?
                .ok_or_else(|| err("missing scheduled RUN admission"))?;
            let SourceRelativeValue::Admission(admission) = row.value else {
                return Err(err("unexpected scheduled quality result origin"));
            };
            if row.revision >= event.reserved_at.index
                || crate::source::quality::scheduled_origin(request, &admission).is_none()
            {
                return Err(err("quality result does not match its scheduled admission"));
            }
        } else {
            let key = source_subject_key(g, owner.execution_id.as_bytes()).map_err(err)?;
            let row = self
                .optional_record(key)?
                .ok_or_else(|| err("missing attested result subject"))?;
            let SourceRelativeValue::Subject(subject) = row.value else {
                return Err(err("unexpected result subject"));
            };
            let digest = if let Some(gate) = &request.write_gate {
                if gate.issuer_certificate_sha256 != subject.issuer_certificate_sha256
                    || gate.issuer_enrollment_revision != subject.issuer_enrollment_revision
                {
                    return Err(err("write gate issuer differs from attested subject"));
                }
                gate.selection(request).statement_sha256().map_err(err)?
            } else {
                event
                    .intent(QualityResultAction::Reserve)
                    .statement_sha256()
                    .map_err(err)?
            };
            if row.revision >= event.reserved_at.index
                || subject.principal != request.principal
                || subject.tenant != request.target.tenant
                || subject.statement_sha256 != digest
            {
                return Err(err("quality result does not match its original statement"));
            }
        }
        // A late ACK records custody only, even after the coordinator or rule retired.
        let effect = event
            .committed
            .map(|(cut, _)| cut)
            .or(event.cuts.verified_cut())
            .or(event.cuts.start_cut())
            .unwrap_or(event.reserved_at);
        let coordinator = self.historical_actor(
            RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            owner.coordinator_enrollment_revision,
            effect,
        )?;
        if coordinator.logical_id != owner.owner_id
            || coordinator.process_incarnation != owner.owner_incarnation
        {
            return Err(err("quality result coordinator mismatch"));
        }
        self.historical_actor(
            RootActorRole::QualityResultProvider,
            draft.provider_certificate_sha256,
            draft.provider_enrollment_revision,
            event.current(),
        )?;
        for &id in &request.rule_ids {
            match self
                .optional_record(quality_rule_key(g, id).map_err(err)?)?
                .map(|r| r.value)
            {
                Some(SourceRelativeValue::Quality(QualityCell::Rule(rule)))
                    if rule.owner.lance.is_none()
                        && rule.owner.matches(&request.target)
                        && rule.principal == request.principal => {}
                None => {
                    let (dropped, QualityCell::Retired(original)) =
                        self.quality_row(quality_retired_key(g, id).map_err(err)?)?
                    else {
                        return Err(err("missing retained quality result owner"));
                    };
                    if original.lance.is_some()
                        || dropped <= effect.index
                        || !original.matches(&request.target)
                    {
                        return Err(err("quality result belongs to another rule generation"));
                    }
                }
                _ => return Err(err("quality result ownership mismatch")),
            }
        }
        self.check_result_acceptance(event, effect)
    }

    fn check_result_acceptance(
        &mut self,
        event: &QualityEvent,
        effect: PersistedLogId,
    ) -> io::Result<()> {
        use meta_protocol::journal::{
            acceptance::{query_acceptance_key, QueryJournalRecord},
            provider::MAX_JOURNAL_EVENT_BYTES,
        };
        let request = &event.request;
        let key =
            query_acceptance_key(self.generation, &request.owner.execution_id).map_err(err)?;
        let (revision, record) =
            QueryJournalRecord::decode(&self.raw(&key)?, MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
        record.require_at(self.applied_log).map_err(err)?;
        let QueryJournalRecord::Accepted {
            value,
            accepted_transfer,
            terminal_proof,
            terminal_transfer,
            ..
        } = record
        else {
            return Err(err("quality result missing accepted query"));
        };
        if revision > self.applied
            || value.original_owner != request.owner
            || value.subject.principal != request.principal
            || value.subject.tenant != request.target.tenant
            || value.accepted.acceptance_sha256 != request.acceptance_sha256
            || value.assignment_statement_sha256.is_some()
            || accepted_transfer.committed_at.index >= event.reserved_at.index
            || !accepted_transfer
                .committed_at
                .at_or_before(event.reserved_at)
            || terminal_proof.is_some_and(|p| p.reserved_at.index <= effect.index)
            || terminal_transfer.is_some_and(|t| t.transfer.reserved_at.index <= effect.index)
        {
            return Err(err("quality result is outside original accepted execution"));
        }
        Ok(())
    }
}

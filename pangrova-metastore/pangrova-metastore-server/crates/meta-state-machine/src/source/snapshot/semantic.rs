//! Semantic versions and their unique digest indexes share one committed revision.
//! A publication may only point back to a validated version of this exact view.
use super::{err, AclIdentity, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::{
    object::transfer::require_historical_actor,
    root::directory::{self, RootActorEnrollment, RootActorProcess, RootActorRole},
    source::{
        policy::{source_scope_policy_key, SourceScopePolicy},
        semantic::{
            semantic_version_key, SemanticAction, SemanticCell, SemanticIntent, SemanticMutation,
            SemanticTransfer,
        },
        subject::source_subject_key,
    },
    storage::PersistedLogId,
};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    fn semantic_row(&mut self, key: Vec<u8>) -> io::Result<(u64, SemanticCell)> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing semantic view row"))?;
        let SourceRelativeValue::Semantic(value) = row.value else {
            return Err(err("semantic row type mismatch"));
        };
        Ok((row.revision, value))
    }

    fn historical_actor(
        &mut self,
        role: RootActorRole,
        certificate: [u8; 32],
        original: u64,
        at: PersistedLogId,
    ) -> io::Result<RootActorEnrollment> {
        let raw =
            self.raw(&directory::actor_enrollment_key(self.generation, certificate).map_err(err)?)?;
        let (rev, enrollment) = RootActorEnrollment::decode(&raw).map_err(err)?;
        let key = RootActorProcess::for_actor(&enrollment)
            .map_err(err)?
            .key(self.generation)
            .map_err(err)?;
        let (process_rev, process) = RootActorProcess::decode(&self.raw(&key)?).map_err(err)?;
        require_historical_actor(
            at,
            self.applied_log,
            original,
            role,
            certificate,
            rev,
            &enrollment,
            process_rev,
            &process,
        )
        .map_err(err)?;
        Ok(enrollment)
    }

    fn check_pending_definition(&mut self, slot: &SemanticTransfer) -> io::Result<()> {
        slot.require_at(self.applied_log).map_err(err)?;
        let request = &slot.request;
        let draft = &slot.draft;
        let owner = &request.owner;
        let (policy_revision, policy) = SourceScopePolicy::decode(
            &self.raw(&source_scope_policy_key(self.generation).map_err(err)?)?,
        )
        .map_err(err)?;
        draft
            .require_policy(request, &policy.frame_provider)
            .map_err(err)?;
        if policy_revision >= slot.reserved_at.index
            || owner.coordinator_enrollment_revision >= slot.reserved_at.index
            || draft.provider_enrollment_revision >= slot.reserved_at.index
        {
            return Err(err("semantic definition reservation predates authority"));
        }
        let key =
            source_subject_key(self.generation, owner.execution_id.as_bytes()).map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("semantic definition lacks its original subject"))?;
        let SourceRelativeValue::Subject(subject) = row.value else {
            return Err(err("semantic definition subject kind mismatch"));
        };
        let reserve = SemanticIntent {
            request: request.clone(),
            mutation: SemanticMutation::Create {
                draft: Box::new(draft.clone()),
                action: SemanticAction::Reserve,
            },
        };
        if row.revision >= slot.reserved_at.index
            || subject.principal != request.principal
            || subject.tenant != request.id.tenant
            || subject.statement_sha256 != reserve.statement_sha256().map_err(err)?
        {
            return Err(err(
                "semantic definition reservation differs from attested query",
            ));
        }
        // A provider may record a late ACK after the DDL owner ceased being current.
        // Only a subsequent verification needs the owner to have remained enrolled then.
        let last_effect = slot
            .cuts
            .verified_cut()
            .or(slot.cuts.start_cut())
            .unwrap_or(slot.reserved_at);
        let principal = self.historical_actor(
            RootActorRole::Coordinator,
            owner.coordinator_certificate_sha256,
            owner.coordinator_enrollment_revision,
            last_effect,
        )?;
        if principal.logical_id != owner.owner_id
            || principal.process_incarnation != owner.owner_incarnation
        {
            return Err(err("semantic definition coordinator identity mismatch"));
        }
        self.historical_actor(
            RootActorRole::SemanticDefinitionProvider,
            draft.provider_certificate_sha256,
            draft.provider_enrollment_revision,
            slot.cuts
                .verified_cut()
                .or(slot.cuts.ack_cut())
                .unwrap_or(last_effect),
        )?;
        Ok(())
    }
    pub(super) fn check_semantic(&mut self, revision: u64, cell: &SemanticCell) -> io::Result<()> {
        match cell {
            SemanticCell::Transfer(transfer) => self.check_pending_definition(transfer)?,
            SemanticCell::Version(version) => {
                self.acl(AclIdentity::Tenant(version.id.tenant.clone()))?;
                version.require_at(self.applied_log).map_err(err)?;
                let expected = SemanticCell::Digest(version.digest_index());
                let (index_revision, index) =
                    self.semantic_row(expected.key(self.generation).map_err(err)?)?;
                if index != expected
                    || index_revision != revision
                    || version.created_at > self.clock
                {
                    return Err(err("semantic version and digest index differ"));
                }
            }
            SemanticCell::Digest(index) => {
                let key =
                    semantic_version_key(self.generation, &index.id, index.version).map_err(err)?;
                let (version_revision, SemanticCell::Version(version)) = self.semantic_row(key)?
                else {
                    return Err(err("semantic digest lacks its original version"));
                };
                index.require_version(&version).map_err(err)?;
                if revision != version_revision {
                    return Err(err("semantic digest points to a foreign version"));
                }
            }
            SemanticCell::Publication(head) => {
                let key = semantic_version_key(self.generation, &head.id, head.active_version)
                    .map_err(err)?;
                let (version_revision, SemanticCell::Version(version)) = self.semantic_row(key)?
                else {
                    return Err(err("semantic publication lacks its original version"));
                };
                head.require_version(&version).map_err(err)?;
                if version_revision >= revision || head.published_at > self.clock {
                    return Err(err(
                        "semantic publication is not backed by a validated prior version",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::tests::{semantic_version, source_test_db};
    use meta_protocol::{
        command::InstantValue,
        source::{
            acl::{AclCell, TenantAuthority, TenantQueryLimits},
            publication::validate_source_relative_record,
            semantic::{SemanticPublication, SemanticValidation},
        },
        storage::PersistedLogId,
    };
    use meta_storage::{AtomicBatch, CommitOutcome, Family};

    fn log(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn time(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    #[test]
    fn semantic_snapshot_joins_the_selected_generation_and_rejects_torn_indexes() {
        let (root, db, limits) = source_test_db("semantic-snapshot");
        let version = semantic_version();
        let index = SemanticCell::Digest(version.digest_index());
        let head = SemanticCell::Publication(SemanticPublication {
            id: version.id.clone(),
            active_version: version.version,
            epoch: 1,
            publisher: version.owner.clone(),
            published_at: time(7),
        });
        let tenant = AclCell::Tenant(TenantAuthority {
            tenant: version.id.tenant.clone(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
            query_limits: TenantQueryLimits {
                max_concurrent_queries: 10,
                max_queued_queries: 10,
                max_daily_query_count: 100,
                max_daily_scan_bytes: 10000,
            },
        });
        let row = SemanticCell::Version(Box::new(version.clone()));
        let mut batch = AtomicBatch::new(limits);
        batch
            .put(
                Family::State,
                &tenant.identity().key(2).unwrap(),
                &tenant.encode(1).unwrap(),
            )
            .unwrap();
        for (cell, rev) in [(&index, 6), (&row, 6), (&head, 7)] {
            batch
                .put(
                    Family::State,
                    &cell.key(2).unwrap(),
                    &cell.encode(rev).unwrap(),
                )
                .unwrap();
        }
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let check = |view: &meta_storage::ReadView<'_>, cell: &SemanticCell, rev, generation| {
            let mut context =
                SourceSnapshotContext::new(view, generation, log(9), time(9), &provider, 6, 65536)
                    .unwrap();
            let key = cell.key(generation).unwrap();
            let raw = cell.encode(rev).unwrap();
            let record = validate_source_relative_record(false, &key[9..], &raw).unwrap();
            context.check(&record)
        };
        {
            let selected = db.read_view().unwrap();
            assert!(check(&selected, &row, 6, 2).is_ok());
            assert!(check(&selected, &index, 6, 2).is_ok());
            assert!(check(&selected, &head, 7, 2).is_ok());
            assert!(check(&selected, &head, 7, 3).is_err());
            assert!(check(&selected, &head, 6, 2).is_err());
            assert!(check(&selected, &index, 7, 2).is_err());
            let mut damage = AtomicBatch::new(limits);
            damage
                .delete(Family::State, &index.key(2).unwrap())
                .unwrap();
            let mut invalid = version;
            invalid.validation = SemanticValidation::Invalid("changed".into());
            damage
                .put(
                    Family::State,
                    &row.key(2).unwrap(),
                    &SemanticCell::Version(Box::new(invalid)).encode(6).unwrap(),
                )
                .unwrap();
            assert_eq!(db.commit(damage).unwrap(), CommitOutcome::Applied);
            let changed = db.read_view().unwrap();
            assert!(check(&changed, &row, 6, 2).is_err());
            assert!(check(&changed, &head, 7, 2).is_err());
            assert!(check(&selected, &head, 7, 2).is_ok());
        }
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}

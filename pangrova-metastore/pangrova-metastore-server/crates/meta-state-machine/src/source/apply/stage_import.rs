// SPDX-License-Identifier: Apache-2.0
//! Persist a request, not a discovery result or a grant to publish files.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::file::{
        import::{self, Intent, Job, Observation, Query, Submission},
        FileRegistryObservation, FileSpaceType, FileStorageType,
    },
};

fn current_scope(
    selected: &mut Selected<'_, '_>,
    o: &Submission,
) -> io::Result<Option<([u8; 32], u64)>> {
    let g = selected.generation;
    let Some(stage) = file::registry::by_id(g, &o.stage, |k| selected.source(k))? else {
        return Ok(None);
    };
    if stage.space_type != FileSpaceType::Stage
        || !stage.external
        || stage.updated_at != o.stage_revision
        || stage.storage_profile != o.profile
    {
        return Ok(None);
    }
    let Some(profile) = file::registry::current_profile(g, &o.profile, |k| selected.source(k))?
    else {
        return Ok(None);
    };
    if profile.incarnation_id != o.profile_incarnation
        || profile.revision != o.profile_revision
        || profile.definition.storage_type != FileStorageType::S3
    {
        return Ok(None);
    }
    let tenant = &o.table.tenant;
    let Some(owned) = load_acl(selected, tenant, &o.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    let permitted = |check| acl.require_file_acl(&o.principal, tenant, &check).is_ok();
    if !["USAGE_STAGE", "READ_STAGE"].iter().all(|p| {
        permitted(FileAclCheck {
            object: FileAclObject::Stage,
            privilege: (*p).into(),
            catalog: Some(stage.catalog.clone()),
            schema: Some(stage.schema.clone()),
            name: Some(stage.name.clone()),
        })
    }) || !permitted(FileAclCheck {
        object: FileAclObject::StorageProfile,
        privilege: "READ_STORAGE_PROFILE".into(),
        catalog: None,
        schema: None,
        name: Some(o.profile.clone()),
    }) || acl.require_insert(&o.principal, &o.table).is_err()
    {
        return Ok(None);
    }
    let Some(SourceCell::Head(head)) = selected.source(
        published::source_head_identity_key(g, &o.table, &o.catalog_incarnation).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(c)) =
        selected.catalog(catalog::catalog_current_key(g, &o.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if head.source.table_uuid().map_err(err)? != o.table_id
        || head.source.table_id != o.physical_table_id
        || head.source.table != o.table
        || head.source.deployment_revision != o.catalog_revision
        || head.source.deployment_incarnation != o.catalog_incarnation
        || head.version < o.base_version
        || c.require_lance_source(
            &o.table,
            &o.catalog_incarnation,
            o.catalog_revision,
            &head.source.dataset_uri,
        )
        .is_err()
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((
        head.source.stable_scope(&head.schema_sha256).map_err(err)?,
        head.version,
    )))
}

fn qualified(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, [u8; 32], u64)>> {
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
    Ok(current_scope(selected, &intent.original)?.map(|(scope, version)| (expiry, scope, version)))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &Intent,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    Ok(qualified(selected, intent, target, now)?.map(|(expiry, _, _)| expiry))
}

fn current(selected: &mut Selected<'_, '_>, id: &[u8; 16]) -> io::Result<Observation> {
    let key = import::key(selected.generation, id).map_err(err)?;
    match selected.table_cell(key)? {
        Some((revision, SourceCell::StageImport(job))) => Ok(Some((revision, job))),
        None => Ok(None),
        _ => Err(err("unexpected Stage request row")),
    }
}

pub(in crate::source) fn read(
    selected: &mut Selected<'_, '_>,
    q: &Query,
) -> io::Result<Option<FileRegistryObservation>> {
    q.validate().map_err(err)?;
    if !active_tenant_member(selected, &q.tenant, &q.principal)? {
        return Ok(None);
    }
    let row = current(selected, &q.import_id)?;
    if let Some((_, job)) = &row {
        let o = &job.original;
        if o.table.tenant != q.tenant
            || o.principal != q.principal
            || current_scope(selected, o)?.is_none_or(|(scope, _)| scope != job.stable_scope)
        {
            return Ok(None);
        }
    }
    Ok((!selected.exhausted).then_some(FileRegistryObservation::StageImport(row)))
}

fn transition(
    row: Observation,
    i: &Intent,
    scope: [u8; 32],
    version: u64,
) -> Result<Box<Job>, PlanError> {
    match row {
        None if i.expected == 0 && i.original.base_version == version => Ok(Box::new(Job {
            original: i.original.clone(),
            stable_scope: scope,
            cancelled: false,
        })),
        Some((revision, mut existing))
            if i.expected == revision
                && existing.original == i.original
                && existing.stable_scope == scope
                && !existing.cancelled =>
        {
            existing.cancelled = true;
            Ok(existing)
        }
        _ => Err(PlanError::Rejected(SourceAuthorityRejection::Conflict)),
    }
}

impl Transition<'_> {
    pub(super) fn stage_import(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, scope, version)) = qualified(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(receipt) = self.admit(selected)? {
            if receipt.operation_id != cmd.operation_id
                || receipt.intent_sha256 != cmd.intent_sha256
                || receipt.absolute_deadline != cmd.absolute_deadline
                || cmd.intent.require_outcome(&receipt.outcome).is_err()
            {
                return Err(PlanError::Denied);
            }
            return Ok(Mutation {
                changes: vec![],
                receipt,
                entered_now: false,
            });
        }
        let id = &i.original.import_id;
        let key = import::key(selected.generation, id).map_err(err)?;
        let row = current(selected, id)?;
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let applied_revision = self.applied.index;
        let value = SourceCell::StageImport(transition(row, i, scope, version)?)
            .encode(applied_revision)
            .map_err(err)?;
        Ok(Mutation {
            changes: vec![Change::Put(key, value)],
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::StageImport(i.digest().map_err(err)?),
            },
            entered_now: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::source::publication::SourceCell;

    // Same V1 vector as MetaStageImportIntentsTest. It targets a valid empty Lance table.
    fn command() -> Intent {
        let mut p = vec![1];
        p.extend([1; 16]);
        fn text(p: &mut Vec<u8>, s: &str) {
            p.extend((s.len() as u16).to_be_bytes());
            p.extend(s.as_bytes());
        }
        for s in ["alice", "tenant", "c", "s", "t"] {
            text(&mut p, s);
        }
        p.extend([2; 16]);
        p.extend(5u64.to_be_bytes());
        p.extend(123000u32.to_be_bytes());
        text(&mut p, "profile");
        p.extend([3; 16]);
        p.extend(7u64.to_be_bytes());
        p.extend([4; 16]);
        text(&mut p, "catalog-instance");
        p.extend(8u64.to_be_bytes());
        p.extend(0u64.to_be_bytes());
        text(&mut p, "physical");
        text(&mut p, "blob");
        p.extend([5; 32]);
        p.extend([0, 1, 0, 1]);
        text(&mut p, "p/a");
        text(&mut p, "v1");
        p.extend(9u64.to_be_bytes());
        Intent {
            certificate: [6; 32],
            enrollment: 11,
            coordinator: "coord".into(),
            incarnation: "process".into(),
            expected: 0,
            original: Submission::decode(p).unwrap(),
        }
    }

    #[test]
    fn request_and_receipt_bind_every_original_byte() {
        let i = command();
        let hash = i.digest().unwrap();
        assert_eq!(
            meta_common::hex::encode_lower(&hash),
            "bc0552286fd208053a4d67a3c9efed529088a23a13e955a89f65bda6bf090e0f"
        );
        let request = SourceIntent::StageImport(Box::new(i.clone()));
        let mut body = request.encode_body().unwrap();
        assert_eq!(SourceIntent::decode_body(64, &body).unwrap(), request);
        body.push(0);
        assert!(SourceIntent::decode_body(64, &body).is_err());
        request
            .require_outcome(&SourceOutcome::StageImport(hash))
            .unwrap();
        let mut cancel = i.clone();
        cancel.expected = 1;
        assert!(request
            .require_outcome(&SourceOutcome::StageImport(cancel.digest().unwrap()))
            .is_err());
        let mut invalid = i.original.bytes().to_vec();
        let at = invalid.windows(3).position(|x| x == b"p/a").unwrap();
        invalid[at..at + 3].copy_from_slice(b"../");
        assert!(Submission::decode(invalid).is_err());
    }

    #[test]
    fn only_the_current_original_can_cancel_after_an_unrelated_head_advance() {
        let mut i = command();
        assert!(transition(None, &i, [7; 32], 1).is_err());
        let Ok(job) = transition(None, &i, [7; 32], 0) else {
            panic!("initial request rejected")
        };
        let cell = SourceCell::StageImport(job.clone());
        assert_eq!(
            cell.key(1).unwrap(),
            import::key(1, &i.original.import_id).unwrap()
        );
        assert_eq!(
            SourceCell::decode(&cell.encode(12).unwrap()).unwrap(),
            (12, cell)
        );
        let row = Some((12, job));
        assert!(transition(row.clone(), &i, [7; 32], 0).is_err());
        i.expected = 11;
        assert!(transition(row.clone(), &i, [7; 32], 1).is_err());
        i.expected = 12;
        assert!(transition(row.clone(), &i, [8; 32], 1).is_err());
        let mut changed = i.original.bytes().to_vec();
        *changed.last_mut().unwrap() = 10;
        let mut other = i.clone();
        other.original = Submission::decode(changed).unwrap();
        assert!(transition(row.clone(), &other, [7; 32], 1).is_err());
        let Ok(cancelled) = transition(row, &i, [7; 32], 1) else {
            panic!("cancel rejected")
        };
        assert!(cancelled.cancelled);
        assert!(transition(Some((13, cancelled)), &i, [7; 32], 1).is_err());
    }
}

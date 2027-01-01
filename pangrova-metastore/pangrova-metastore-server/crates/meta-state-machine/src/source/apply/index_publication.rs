// SPDX-License-Identifier: Apache-2.0
//! Resolve source and builder in the transaction that publishes the immutable generation.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorPurpose,
    managed::iceberg::{IcebergInputRequest, IcebergReadPurpose},
    source::indexing::{
        self,
        build::Build,
        publication::{self, Intent, Published},
    },
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    i: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(SourceAuthorization, Box<Build>)>> {
    let o = &i.owner;
    let Some(until) = selected.coordinator_owner_purpose(
        o.certificate,
        o.enrollment,
        &o.coordinator,
        &o.incarnation,
        route,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let g = selected.generation;
    let Some(SourceCell::IndexBuild(b)) = selected.source(i.id.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let Some(until)=super::index_rebuild::physical_term(selected,&b,o,route,now,until)? else{return Ok(None);};
    if !i.matches(&b) {
        return Ok(None);
    }
    let t = &b.target;
    let Some(binding) = crate::source::table::identity::binding(selected, t, &b.principal, true)?
    else {
        return Ok(None);
    };
    if binding.root_sha256 != b.root || binding.catalog_revision != i.catalog_revision {
        return Ok(None);
    }
    let Some(SourceCell::Index(d)) = selected.source(indexing::key(g, t).map_err(err)?)? else {
        return Ok(None);
    };
    if d.target != *t
        || !b.matches(&d)
        || d.revision != i.directory_revision
        || !d.rows.iter().any(|r| {
            !r.identity.dropped
                && r.identity.index_id == i.id.index
                && r.identity.generation == i.id.generation
                && r.updated == i.expected
                && r.updated <= now
        })
    {
        return Ok(None);
    }
    let Some(AuthorizedSource {
        mut expires,
        roster,
        data,
        ..
    }) = authorized_source(
        selected,
        &b,
        i.authorization_revision,
        i.catalog_revision,
        &i.physical,
        until,
        now,
    )?
    else {
        return Ok(None);
    };
    // A positive publication, including an empty one, needs the complete signed
    // native roster. An unsigned or missing inventory is never evidence of zero.
    if roster.is_none()
        || data.len() != i.files.len()
        || !i.files.iter().all(|file| data.contains(&file.data))
    {
        return Ok(None);
    }
    if let Some(SourceCell::IndexPin(pin)) =
        selected.source(indexing::pin::key(g, &i.id, &i.owner).map_err(err)?)?
    {
        if pin.coverage.is_some() != roster.is_some() {
            return Ok(None);
        }
        if let Some(proof) = pin.coverage {
            if roster != Some(proof.roster) || proof.through <= now {
                return Ok(None);
            }
            expires = expires.min(proof.through);
        }
    }
    Ok((!selected.exhausted).then_some((
        SourceAuthorization {
            expires_at: Some(expires),
        },
        b,
    )))
}

pub(super) struct AuthorizedSource {
    pub(super) expires: InstantValue,
    pub(super) roster: Option<[u8; 32]>,
    pub(super) data: std::collections::BTreeSet<String>,
    pub(super) table: String,
    pub(super) metadata: meta_protocol::object::ImmutableObjectRef,
}

pub(super) fn authorized_source(
    selected: &mut Selected<'_, '_>,
    b: &Build,
    authorization: u64,
    catalog: u64,
    physical: &[u8; 32],
    until: InstantValue,
    now: InstantValue,
) -> io::Result<Option<AuthorizedSource>> {
    let t = &b.target;
    let request = IcebergInputRequest {
        tenant: t.tenant.clone(),
        principal: b.principal.clone(),
        authorization_revision: authorization,
        catalog: t.catalog.clone(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: catalog,
        schema: t.schema.clone(),
        table: t.table.clone(),
        table_uuid: Some(t.table_uuid),
        snapshot: Some(b.definition.snapshot.clone()),
        purpose: IcebergReadPurpose::Select,
    };
    if request.validate().is_err() {
        return Ok(None);
    }
    let Some(input) =
        crate::source::read::select_iceberg_input(selected, &request, now, until, false)?
    else {
        return Ok(None);
    };
    if input.snapshot != b.definition.snapshot
        || !indexing::publication::matches_physical(
            physical,
            b.definition.snapshot.head_revision,
            &input.table,
        )
        || input.table.column_tags.requires_mask()
        || input.policy.row_filter.is_some()
        || input.policy.columns.is_empty()
        || input
            .policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
        || b.definition.columns.iter().any(|name| {
            !input
                .policy
                .columns
                .iter()
                .any(|c| c.name == *name && c.readable && c.mask.is_none())
        })
    {
        return Ok(None);
    }
    let mut data = std::collections::BTreeSet::new();
    let roster = if input.provenance
        == meta_protocol::managed::iceberg::IcebergInputProvenance::SignedMetadata
        && !input.policy.members.is_empty()
    {
        use meta_protocol::source::acl::IcebergReadRole;
        let Some((scheme, rest)) = input.table.location.split_once("://") else {
            return Ok(None);
        };
        let Some((host, key)) = rest.split_once('/') else {
            return Ok(None);
        };
        if !matches!(
            (scheme, input.policy.metadata.provider),
            ("s3", meta_protocol::object::ObjectProvider::S3)
                | ("oss", meta_protocol::object::ObjectProvider::Oss)
        ) || host.is_empty()
            || key.is_empty()
        {
            return Ok(None);
        }
        let prefix = format!("{}/", key.trim_end_matches('/'));
        for m in &input.policy.members {
            if m.revision.provider != input.policy.metadata.provider
                || m.revision.scope_sha256 != input.policy.metadata.scope_sha256
                || !m.revision.object_key.starts_with(&prefix)
                || m.role == IcebergReadRole::Delete
            {
                return Ok(None);
            }
            if m.role == IcebergReadRole::Data
                && !data.insert(format!("{scheme}://{host}/{}", m.revision.object_key))
            {
                return Ok(None);
            }
        }
        Some(input.policy.roster_sha256().map_err(err)?)
    } else {
        None
    };
    Ok((!selected.exhausted).then_some(AuthorizedSource {
        expires: until.min(input.valid_through),
        roster,
        data,
        table: input.table.location,
        metadata: input.policy.metadata,
    }))
}

impl Transition<'_> {
    pub(super) fn index_publication(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let Some((_, build)) = authorize(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(old) = self.admit_ddl(selected)? {
            return Ok(old);
        }
        let g = selected.generation;
        let Some((v, _)) = selected.table_cell::<SourceCell>(i.id.key(g).map_err(err)?)? else {
            return Err(conflict());
        };
        if v != i.claim_revision
            || !build
                .claim
                .as_ref()
                .is_some_and(|c| c.owner == i.owner && c.heartbeat <= cmd.observed_at)
        {
            return Err(conflict());
        }
        let pin_key = indexing::pin::key(g, &i.id, &i.owner).map_err(err)?;
        let Some(SourceCell::IndexPin(pin)) = selected.source(pin_key)? else {
            return Err(conflict());
        };
        if pin.id != i.id
            || pin.owner != i.owner
            || pin.phase != indexing::pin::Phase::Drained
            || pin.source.authorization_revision != i.authorization_revision
            || pin.source.catalog_revision != i.catalog_revision
            || pin.source.directory_revision != i.directory_revision
            || pin.source.physical != i.physical
            || pin
                .source
                .logical
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
                != i.source
        {
            return Err(conflict());
        }
        let claim = build.claim.as_ref().ok_or_else(conflict)?;
        if claim.reserved != claim.sealed || claim.sealed as usize != i.files.len() {
            return Err(conflict());
        }
        let mut sequences = std::collections::BTreeSet::new();
        for file in &i.files {
            if file.sequence >= u64::from(claim.sealed) || !sequences.insert(file.sequence) {
                return Err(conflict());
            }
            let key = indexing::custody::key(g, &i.id, &i.owner, file.sequence).map_err(err)?;
            let Some(SourceCell::IndexArtifact(row)) = selected.source(key)? else {
                return Err(conflict());
            };
            if row.id != i.id || row.owner != i.owner || row.sealed.as_ref() != Some(file) {
                return Err(conflict());
            }
        }
        let revision = self.applied.index;
        let published = Published {
            intent: i.clone(),
            revision,
            at: cmd.observed_at,
        };
        let head = published.head().map_err(err)?;
        let k = published.key(g).map_err(err)?;
        let h = head.key(g).map_err(err)?;
        if selected.source(k.clone())?.is_some() {
            return Err(conflict());
        }
        if let Some(cell) = selected.source(h.clone())? {
            let SourceCell::IndexHead(previous) = cell else {
                return Err(conflict());
            };
            if previous.id.index != i.id.index
                || previous.id.generation >= i.id.generation
                || previous.at > cmd.observed_at
                || previous.revision >= revision
            {
                return Err(conflict());
            }
            let Some(SourceCell::IndexHistory(old)) =
                selected.source(publication::history_key(g, &previous.id).map_err(err)?)?
            else {
                return Err(conflict());
            };
            if old.head().map_err(err)? != previous {
                return Err(conflict());
            }
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes: vec![
                Change::Put(
                    k,
                    SourceCell::IndexHistory(Box::new(published))
                        .encode(revision)
                        .map_err(err)?,
                ),
                Change::Put(
                    h,
                    SourceCell::IndexHead(head).encode(revision).map_err(err)?,
                ),
            ],
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::IndexPublication(i.digest().map_err(err)?),
            },
        })
    }
}

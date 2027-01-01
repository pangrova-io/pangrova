// SPDX-License-Identifier: Apache-2.0
//! One exact foreground query claim. Dataset leases are not foreground grants.
use super::*;
use meta_protocol::command::InstantValue;
use meta_protocol::source::lance::reader::{self, Cell, Intent as ReaderIntent, Pin};
use meta_protocol::source::lance::{self, Slot};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(owner) = selected.ddl_owner(&intent.owner, route, now)? else {
        return Ok(None);
    };
    if owner.anchor.query_tenant.as_deref() != Some(&intent.actor.tenant)
        || owner.anchor.coordinator_work.is_some()
    {
        return Ok(None);
    }
    let Some(admitted) = selected.admission(intent.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if selected.subject(intent.owner.execution_id.as_bytes())?.is_some() {
        // Only the same foreground writer may also own its independently granted source read.
        // A scheduled task/DDL subject or a SELECT for another operation cannot reuse this exception.
        if intent.purpose != 2 {return Ok(None);}
        let Some(signed) = load_subject(selected, intent.owner.execution_id.as_bytes())? else {return Ok(None)};
        let issuer=signed.current(route,now)?;
        if issuer.require(route,&signed.subject).is_err() || signed.admission!=admitted
            || signed.subject.principal!=intent.actor.principal || signed.subject.tenant!=intent.actor.tenant
            || signed.subject.original_query_admission_sha256!=admitted.commitment().map_err(err)? {return Ok(None);}
    }
    if admitted.owner != intent.actor
        || admitted.expires_at <= now
        || !journal::permits_ddl_statement(
            selected,
            &intent.owner,
            intent.acceptance,
            &admitted,
            now,
            provider,
        )?
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(
                intent.authorization_revision,
            ))
    {
        return Ok(None);
    }
    let expiry = owner
        .member_expires_at
        .min(owner.anchor.anchor.expires_at)
        .min(admitted.expires_at);
    Ok(
        (expiry > now && !selected.exhausted).then_some(SourceAuthorization {
            expires_at: Some(expiry),
        }),
    )
}

/// Untransformed table reads must use the same live policy for FILE and blob receipts.
pub(super) fn untransformed(
    selected: &mut Selected<'_, '_>,
    t: &meta_protocol::source::acl::TableIdentity,
    principal: &str,
    uuid: [u8; 16],
    incarnation: &str,
    need_insert: bool,
) -> io::Result<bool> {
    let Some(owned) = load_acl(selected, &t.tenant, principal)? else {
        return Ok(false);
    };
    let refs = owned.refs();
    let acl = owned.view(&refs);
    if acl.require_active(principal, &t.tenant).is_err()
        || !read::semantic::visible_catalog(selected, &t.tenant, &t.catalog)?
        || acl
            .require_scope_privilege(
                principal,
                &t.tenant,
                &t.catalog,
                Some(&t.schema),
                Some(&t.table),
                "SELECT",
            )
            .is_err()
        || need_insert && acl.require_insert(principal, t).is_err()
        || !selected.lance_scope(&acl, t, principal, if need_insert { &["SELECT","INSERT"] } else { &["SELECT"] })?
        || owned.grants.iter().flat_map(|r| &r.grants).any(|grant| {
            grant.column.as_deref().is_some_and(|c| c != "*")
                && [&grant.catalog, &grant.schema, &grant.table]
                    .into_iter()
                    .zip([&t.catalog, &t.schema, &t.table])
                    .all(|(scope, expected)| {
                        scope.as_ref().is_none_or(|v| v == "*" || v == expected)
                    })
        })
        || selected
            .acl(AclIdentity::PaimonRead(t.clone(), principal.to_owned()))?
            .is_some()
        || selected
            .acl(AclIdentity::GeneratedWrite(t.clone(), principal.to_owned()))?
            .is_some()
        || selected
            .acl(AclIdentity::IcebergRead(t.tenant.clone(),uuid,principal.to_owned()))?
            .is_some()
        || selected
            .acl(AclIdentity::LanceProtectedRead(
                t.clone(),
                incarnation.to_owned(),
            ))?
            .is_some()
    {
        return Ok(false);
    }
    Ok(true)
}

// Both current exact table grant and committed native version are selected in the same state cut.
// The internal retained lookup has already verified UUID, incarnation, schema, source membership and pointer.
pub(in crate::source) fn raw_source(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    now: InstantValue,
) -> io::Result<
    Option<(
        lance::Declaration,
        published::SourceHead,
        lance::PositiveBlobHead,
    )>,
> {
    let t = &intent.table;
    let g = selected.generation;
    if !untransformed(selected, t, &intent.actor.principal, intent.uuid,
        &intent.incarnation, intent.purpose == 2)? {
        return Ok(None);
    }
    let Some(CatalogCell::Current(c)) =
        selected.catalog(catalog::catalog_current_key(g, &t.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Head(head)) = selected
        .source(published::source_head_identity_key(g, t, &intent.incarnation).map_err(err)?)?
    else {
        return Ok(None);
    };
    let source = &head.source;
    let name = lance::namespace::Name::for_source(source);
    if head.version < intent.version
        || head.ordinary.is_some()
        || source.table != *t
        || source.deployment_incarnation != intent.incarnation
        || source.deployment_revision != intent.catalog_revision
        || source.table_uuid().map_err(err)? != intent.uuid
        || c.require_lance_source(
            t,
            &intent.incarnation,
            intent.catalog_revision,
            &source.dataset_uri,
        )
        .is_err()
    {
        return Ok(None);
    }
    let Some(SourceCell::LanceNamespace(ns)) = selected.source(name.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let physical = Slot::Physical(source.clone());
    if !ns.live
        || ns.name != name
        || selected.source(physical.key(g).map_err(err)?)?
            != Some(SourceCell::LanceDeclaration(Box::new(physical)))
    {
        return Ok(None);
    }
    let Some(SourceCell::LanceDeclaration(row)) =
        selected.source(lance::declaration_key(g, intent.uuid).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Slot::Document(declaration) = *row else {
        return Ok(None);
    };
    if declaration.source != *source || declaration.schema_sha256 != head.schema_sha256 {
        return Ok(None);
    }
    let Some(historical) = accepted(selected, &head, intent.version)? else {
        return Ok(None);
    };
    let Some(original) =
        super::lance_declaration::positive_blob::select(selected, &historical, now)?
    else {
        return Ok(None);
    };
    if !historical
        .accepted
        .as_ref()
        .is_some_and(|r| r.blob_field_id == intent.field)
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((declaration, historical, original)))
}

/// Lookup the immutable origin index inserted by the same commit, never provider HEAD or a version guessed from a name.
pub(in crate::source) fn accepted(
    selected: &mut Selected<'_, '_>,
    head: &published::SourceHead,
    version: u64,
) -> io::Result<Option<published::SourceHead>> {
    if version == 0 || version > head.version {
        return Ok(None);
    }
    if version == head.version {
        return Ok(Some(head.clone()));
    }
    let g = selected.generation;
    let Some((revision, SourceCell::BlobRetentionOrigin(origin))) = selected
        .table_cell::<SourceCell>(
            lance::retention::Origin::key_for(g, head.source.table_uuid().map_err(err)?, version)
                .map_err(err)?,
        )?
    else {
        return Ok(None);
    };
    if origin.accepted_revision != revision || origin.version != version {
        return Ok(None);
    }
    let Some(SourceCell::Reservation(r)) = selected
        .source(published::original_reservation_key(g, &origin.fingerprint).map_err(err)?)?
    else {
        return Ok(None);
    };
    if r.source != head.source
        || r.fingerprint != origin.fingerprint
        || r.candidate.version != version
        || r.candidate.schema_sha256 != head.schema_sha256
        || r.candidate.commitment(&r.source).map_err(err)? != origin.root
    {
        return Ok(None);
    }
    Ok(Some(published::SourceHead {
        source: r.source,
        head_revision: r
            .base_head_revision
            .checked_add(1)
            .ok_or_else(|| err("head overflow"))?,
        version,
        rows: r.candidate.rows,
        schema_sha256: r.candidate.schema_sha256,
        ordinary: None,
        accepted: Some(r.candidate),
    }))
}

fn observed(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    now: InstantValue,
) -> io::Result<Option<Pin>> {
    let Some((d, h, original)) = raw_source(selected, intent, now)? else {
        return Ok(None);
    };
    let Some(root) = h.accepted else {
        return Ok(None);
    };
    Ok(Some(Pin {
        intent: intent.clone(),
        fingerprint: root.membership_id,
        root: original.origin.root,
        manifest: root.manifest.content_sha256,
        declaration: d.declaration_sha256,
        schema: d.schema_sha256,
        accepted_at: original.origin.accepted_revision,
    }))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::source) fn read(
    s: &mut Selected<'_, '_>,
    q: &lance::Query,
    who: &reader::Selection,
    route: &MetaScopeRoute,
    cap: InstantValue,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
    transport: &meta_protocol::source::transport::SourceTransportActor,
) -> io::Result<Option<lance::Observation>> {
    if let Some((old_acl,fp))=who.released {
        if q.by_name() || old_acl==0 || old_acl>q.authorization_revision || who.logical_field.is_some() || who.exact.is_some() || q.custody_counts
            || q.blob_audit.is_some() || q.original.is_some() || q.dataset.is_some() || q.maintenance.is_some() || q.protected.is_some()
            || q.append.is_some() || who.pin==[0;32] || q.physical_id.is_empty() || q.dataset_uri.is_empty(){return Ok(None);}
        let Some((owner,acceptance,retired,terminal))=journal::retired_foreground_reader_owner(s,&who.execution,&q.principal,&q.table.tenant,now)?
            else{return Ok(None);};
        if acceptance!=who.acceptance || owner.owner_id!=q.coordinator || owner.owner_incarnation!=q.incarnation
            || owner.coordinator_certificate_sha256!=transport.certificate_sha256 || owner.coordinator_enrollment_revision!=transport.enrollment_revision {
            return Ok(None);
        }
        let i=ReaderIntent{owner,acceptance,actor:meta_protocol::source::session::SqlOwner{principal:q.principal.clone(),tenant:q.table.tenant.clone()},
            authorization_revision:old_acl,table:q.table.clone(),incarnation:q.catalog_incarnation.clone(),catalog_revision:q.catalog_revision,
            uuid:q.table_uuid,version:who.version,field:who.field,purpose:1};
        let Some((declaration,held,original))=raw_source(s,&i,now)? else{return Ok(None);};
        let Some(root)=held.accepted.as_ref() else{return Ok(None);};
        if root.membership_id!=fp || original.origin.fingerprint!=fp || held.source.table_id!=q.physical_id
            || held.source.dataset_uri!=q.dataset_uri || root.commitment(&held.source).map_err(err)?!=original.origin.root {return Ok(None);}
        let pin=Pin{intent:i.clone(),fingerprint:fp,root:original.origin.root,manifest:root.manifest.content_sha256,
            declaration:declaration.declaration_sha256,schema:declaration.schema_sha256,accepted_at:original.origin.accepted_revision};
        let op=i.operation_id().map_err(err)?;
        let Some(receipt)=read::retained_lance_reader_receipt(s,route,&op)? else{return Ok(None);};
        if pin.digest().map_err(err)?!=who.pin || receipt.operation_id!=op || receipt.intent_sha256!=published::SourceAuthorityCommand::intent_digest(
                &route.scope_id,&op,receipt.absolute_deadline,&published::SourceIntent::LanceBlobReader(Box::new(i.clone()))).map_err(err)?
            || receipt.outcome!=SourceOutcome::LanceBlobReader((i.digest().map_err(err)?,who.pin)) || receipt.applied_revision<=pin.accepted_at
            || receipt.applied_revision>=retired {return Ok(None);}
        for entry in [Cell::Owner(pin.clone()),Cell::Version(pin)] {if s.source(entry.key(s.generation).map_err(err)?)?.is_some() || s.exhausted{return Ok(None);}}
        return Ok(Some(lance::Observation{name_revision: None, sql_release:Some([receipt.applied_revision,retired,terminal]),custody_counts:None,blob_audit:None,scalar:None,quality:None, protected_policy:None,
            positive_blob:None,data:Vec::new(),declaration,head:held,valid_through:cap}));
    }
    if let Some(name)=&who.logical_field {
        if !q.by_name() || who.pin != [0;32] || who.field!=0 || who.exact.is_some() || q.custody_counts || q.blob_audit.is_some()
            || q.original.is_some() || q.dataset.is_some() || q.maintenance.is_some() || q.protected.is_some() || q.append.is_some()
            || name.is_empty() || name.len()>256 || name=="*" || name.chars().any(char::is_control) {return Ok(None);}
        let Some(admission)=s.admission(who.execution.as_bytes())? else{return Ok(None);};
        if admission.owner.principal!=q.principal || admission.owner.tenant!=q.table.tenant || admission.expires_at<=now
            || !matches!(admission.origin,meta_protocol::source::query::QueryOrigin::Session{..}|meta_protocol::source::query::QueryOrigin::Ordinary)
            || s.subject(who.execution.as_bytes())?.is_some(){return Ok(None);}
        let Some((owner,accepted_query))=journal::accepted_foreground_original(s,&who.execution,&admission)? else{return Ok(None);};
        if accepted_query!=who.acceptance || owner.owner_id!=q.coordinator || owner.owner_incarnation!=q.incarnation
            || owner.coordinator_certificate_sha256!=transport.certificate_sha256
            || owner.coordinator_enrollment_revision!=transport.enrollment_revision{return Ok(None);}
        let Some(SourceCell::Head(head))=s.source(published::source_head_identity_key(s.generation,&q.table,&q.catalog_incarnation).map_err(err)?)?
            else{return Ok(None);};
        let Some(h)=accepted(s,&head,who.version)? else{return Ok(None);};
        let Some(root)=h.accepted.as_ref() else{return Ok(None);};
        let intent=ReaderIntent{owner,acceptance:who.acceptance,actor:admission.owner,authorization_revision:q.authorization_revision,
            table:q.table.clone(),incarnation:q.catalog_incarnation.clone(),catalog_revision:q.catalog_revision,
            uuid:head.source.table_uuid().map_err(err)?,version:who.version,field:root.blob_field_id,purpose:1};
        let Some(expiry)=authorize(s,&intent,route,now,provider)?.and_then(|a|a.expires_at)else{return Ok(None);};
        let Some((declaration,held,origin))=raw_source(s,&intent,now)? else{return Ok(None);};
        if held!=h || !lance::dataset_blob::unique_blob(&declaration.document,name) || s.exhausted{return Ok(None);}
        return Ok(Some(lance::Observation{name_revision: None, sql_release:None, custody_counts:None,blob_audit:None,scalar:None,quality:None, protected_policy:None,positive_blob:Some(origin),
            data:Vec::new(),declaration,head:held,valid_through:cap.min(expiry)}));
    }
    if q.by_name()
        || q.original.is_some()
        || q.dataset.is_some()
        || q.maintenance.is_some()
        || q.protected.is_some()
        || q.append.is_some()
    {
        return Ok(None);
    }
    let mut selected = None;
    for purpose in [1, 2] {
        let key = reader::selected_key(
            s.generation,
            &who.execution,
            &q.table,
            who.version,
            who.field,
            purpose,
        )
        .map_err(err)?;
        let Some(SourceCell::LanceBlobReader(v)) = s.source(key)? else {
            continue;
        };
        let Cell::Owner(pin) = *v else {
            return Err(err("Lance Blob reader key changed kind"));
        };
        if pin.digest().map_err(err)? == who.pin {
            if selected.is_some() {
                return Ok(None);
            }
            selected = Some(pin);
        }
    }
    let Some(pin) = selected else { return Ok(None) };
    let i = &pin.intent;
    if i.owner.execution_id != who.execution
        || i.acceptance != who.acceptance
        || i.actor.principal != q.principal
        || i.table != q.table
        || i.uuid != q.table_uuid
        || i.incarnation != q.catalog_incarnation
        || i.catalog_revision != q.catalog_revision
        || i.version != who.version
        || i.field != who.field
        || i.authorization_revision != q.authorization_revision
        || i.owner.owner_id != q.coordinator
        || i.owner.owner_incarnation != q.incarnation
        || i.owner.coordinator_certificate_sha256 != transport.certificate_sha256
        || i.owner.coordinator_enrollment_revision != transport.enrollment_revision
    {
        return Ok(None);
    }
    let Some(auth) = authorize(s, i, route, now, provider)? else {
        return Ok(None);
    };
    let Some(expiry) = auth.expires_at else {
        return Ok(None);
    };
    let reverse = cell(Cell::Version(pin.clone()));
    let forward = cell(Cell::Owner(pin.clone()));
    let Some((at, f)) = s.table_cell::<SourceCell>(forward.key(s.generation).map_err(err)?)? else {
        return Ok(None);
    };
    if f != forward
        || s.table_cell::<SourceCell>(reverse.key(s.generation).map_err(err)?)?
            != Some((at, reverse))
    {
        return Ok(None);
    }
    let Some((d, held, origin)) = raw_source(s, i, now)? else {
        return Ok(None);
    };
    let resolve_root = who.exact.is_none() && q.physical_id.is_empty() && q.dataset_uri.is_empty();
    if d.declaration_sha256 != pin.declaration
        || d.schema_sha256 != pin.schema
        || !resolve_root && (held.source.table_id != q.physical_id || held.source.dataset_uri != q.dataset_uri)
        || origin.origin.fingerprint != pin.fingerprint
        || origin.origin.root != pin.root
        || origin.origin.accepted_revision != pin.accepted_at
        || !held
            .accepted
            .as_ref()
            .is_some_and(|v| v.manifest.content_sha256 == pin.manifest)
        || s.exhausted
    {
        return Ok(None);
    }
    if let Some((v, exact)) = &who.exact {
        return super::lance_declaration::append::exact(
            s,
            held,
            d,
            *v,
            exact,
            cap.min(expiry),
            now,
        );
    }
    Ok(Some(lance::Observation {
        name_revision: None, sql_release:None, blob_audit:None, custody_counts: None, scalar:None,quality:None, protected_policy: None,
        positive_blob: Some(origin),
        data: Vec::new(),
        head: held,
        declaration: d,
        valid_through: cap.min(expiry),
    }))
}

fn cell(value: Cell) -> SourceCell {
    SourceCell::LanceBlobReader(Box::new(value))
}

pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    now: InstantValue,
) -> io::Result<Option<(u64, Pin)>> {
    let g = selected.generation;
    let Some((at, SourceCell::LanceBlobReader(v))) =
        selected.table_cell::<SourceCell>(intent.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Cell::Owner(pin) = *v else {
        return Err(err("Lance Blob reader owner key changed kind"));
    };
    if pin.intent != *intent || observed(selected, intent, now)?.as_ref() != Some(&pin) {
        return Ok(None);
    }
    let reverse = cell(Cell::Version(pin.clone()));
    if selected.table_cell::<SourceCell>(reverse.key(g).map_err(err)?)? != Some((at, reverse))
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((at, pin)))
}

impl Transition<'_> {
    pub(super) fn lance_blob_reader(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &ReaderIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            if current(selected, intent, cmd.observed_at)?.is_none() {
                return Err(PlanError::Denied);
            }
            return Ok(replay);
        }
        let g = selected.generation;
        let prefix = reader::owner_prefix(g, &intent.owner.execution_id).map_err(err)?;
        let mut count = 0usize;
        let complete = selected.table_range::<SourceCell>(
            &prefix,
            reader::MAX_PER_EXECUTION,
            |_, batch| {
                count += batch.rows.len();
                Ok(())
            },
        )?;
        if !complete || selected.exhausted || count >= reader::MAX_PER_EXECUTION {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let pin = observed(selected, intent, cmd.observed_at)?.ok_or(PlanError::Denied)?;
        let pin_sha256 = pin.digest().map_err(err)?;
        let revision = self.applied.index;
        let mut changes = Vec::with_capacity(2);
        for entry in [cell(Cell::Owner(pin.clone())), cell(Cell::Version(pin))] {
            let key = entry.key(g).map_err(err)?;
            if selected.source(key.clone())?.is_some() {
                return Err(super::refresh::conflict());
            }
            changes.push(Change::Put(key, entry.encode(revision).map_err(err)?));
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::LanceBlobReader((
                    intent.digest().map_err(err)?,
                    pin_sha256,
                )),
            },
        })
    }
}

/// Return the exact two-row preimages for the common terminal-retirement CAS, never on clock expiry alone.
pub(super) fn retire(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
) -> io::Result<(Vec<(Vec<u8>, Vec<u8>)>, Vec<ReaderIntent>)> {
    use meta_storage::{ScanStart, StateFamily};
    let prefix = reader::owner_prefix(generation, &original.execution_id).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut rows = Vec::new();
    let mut intents = Vec::new();
    loop {
        let page = cursor
            .next_page(
                super::super::SOURCE_PAGE_RECORDS,
                super::super::SOURCE_PAGE_BYTES,
            )
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("Lance Blob reader retirement stalled"));
        }
        for record in page.records {
            let (at, SourceCell::LanceBlobReader(v)) =
                SourceCell::decode(&record.value).map_err(err)?
            else {
                return Err(err("Lance Blob reader retirement owner key changed kind"));
            };
            let Cell::Owner(pin) = *v else {
                return Err(err("unexpected Lance Blob reverse index"));
            };
            let owner = &pin.intent.owner;
            if at > applied.index
                || pin.intent.key(generation).map_err(err)? != record.key
                || owner.execution_id != original.execution_id
                || owner.owner_id != original.owner_id
                || owner.owner_incarnation != original.owner_incarnation
                || owner.fence != original.fencing_token
            {
                return Err(err(
                    "Lance Blob reader retirement is not the original execution",
                ));
            }
            let intent = pin.intent.clone();
            let reverse = cell(Cell::Version(pin));
            let key = reverse.key(generation).map_err(err)?;
            let bytes = view
                .read(Family::State, &key)
                .map_err(err)?
                .ok_or_else(|| err("Lance Blob reader lost its reverse index"))?;
            if SourceCell::decode(&bytes).map_err(err)? != (at, reverse) {
                return Err(err("Lance Blob reader changed its held version"));
            }
            rows.push((record.key, record.value));
            rows.push((key, bytes));
            intents.push(intent);
            if intents.len() > reader::MAX_PER_EXECUTION {
                return Err(err("Lance Blob query reader capacity exceeded"));
            }
        }
        if !page.has_more {
            break;
        }
    }
    Ok((rows, intents))
}

// SPDX-License-Identifier: Apache-2.0
//! A directory either contains all current readable heads or is unavailable.
//! An ACL, role roster, publication, or source from another cut is never reused.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        acl::ScopePrivileges,
        materialization::{
            clock_key, heads_prefix, Declaration, MaterializationCell as Cell, MaterializationHead,
            PublicationQuery, PublicationRead, PublishedCommit, PublishedDeclaration, MAX_HEADS,
        },
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

/// Join the tenant clock to the execution grant, including a conditional
/// absence when the tenant has never published a generation.
pub(crate) fn select_publication_revision(
    view: &ReadView<'_>,
    generation: u64,
    previous: u64,
    tenant: &str,
    batch: &mut meta_storage::AtomicBatch,
) -> io::Result<Option<u64>> {
    let Ok(key) = clock_key(generation, tenant) else {
        return Ok(None);
    };
    let raw = view.read(meta_storage::Family::State, &key).map_err(err)?;
    let revision = meta_protocol::source::materialization::clock_revision(tenant, raw.as_deref())
        .map_err(err)?;
    crate::preimage::prior(revision, previous)?;
    batch
        .compare(meta_storage::Family::State, &key, raw.as_deref())
        .map_err(err)?;
    Ok(Some(revision))
}

pub fn read_materialization_publications(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &PublicationQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<PublicationRead>> {
    if query.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(None);
    };
    if let Some(intent)=&query.interval{
        use crate::source::apply::interval_preparation;
        let owner=&intent.request.owner;
        if owner.coordinator_certificate_sha256!=transport.certificate_sha256||owner.coordinator_enrollment_revision!=transport.enrollment_revision{
            return Ok(None)
        }
        let Some((through,(preparation,target_source,before,base)))=interval_preparation::current_original(&mut selected,intent,target,now,provider)?
            else{return Ok(None)};
        let expiry=through.min(valid_through);
        if expiry<=now||selected.exhausted{return Ok(None)}
        return Ok(Some(PublicationRead{
            interval:Some(meta_protocol::source::materialization::IntervalPreparationObservation{preparation,sources:vec![target_source,before,base]}),
            physical:None,retained:None,reader:None,reader_location:None,revision:intent.publication_revision,
            valid_through:expiry,declarations:vec![],rows:vec![],refreshes:vec![],dependencies:vec![],gc:vec![],
        }))
    }
    if let Some(intent) = &query.reader {
        use crate::source::apply::materialization_reader;
        if intent.owner.coordinator_certificate_sha256 != transport.certificate_sha256
            || intent.owner.coordinator_enrollment_revision != transport.enrollment_revision
        {
            return Ok(None);
        }
        let publication = selected.original_publication_revision(&intent.owner)?;
        let Some(auth) = materialization_reader::authorize(
            &mut selected, intent, publication, target, now, provider,
        )? else {
            return Ok(None);
        };
        let Some((revision, row)) = materialization_reader::current(&mut selected, intent, now)? else {
            return Ok(None);
        };
        let through = valid_through.min(row.valid_through).min(auth.expires_at.unwrap_or(valid_through));
        if through <= now || selected.exhausted {
            return Ok(None);
        }
        let location = materialization_reader::native::locations(&mut selected, &row)?;
        if matches!(&row.selection, meta_protocol::source::materialization::ReaderSelection::Pinned(_))
            != location.is_some() || selected.exhausted
        {
            return Ok(None);
        }
        return Ok(Some(PublicationRead {
            interval:None,physical:None,retained:None,
            reader: Some((revision, row)),
            reader_location: location,
            revision: intent.publication_revision,
            valid_through: through,
            declarations: Vec::new(),
            rows: Vec::new(),
            refreshes: Vec::new(),dependencies:vec![],
            gc: Vec::new(),
        }));
    }
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(query.authorization_revision))
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(&mut selected, &query.tenant, &query.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(acl) = owned
        .view(&refs)
        .scope_privileges(&query.principal, &query.tenant)
    else {
        return Ok(None);
    };
    if query.retained.is_some() {
        return retained(&mut selected,query,&acl,now,valid_through);
    }
    if query.physical.is_some() {
        return physical(&mut selected,query,&acl,target,now,valid_through,provider);
    }
    directory(
        &mut selected,
        query,
        now,
        valid_through,
        |selected, row| {
            crate::source::apply::materialization::visible(
                selected,
                &row.identity,
                &acl,
                "SHOW_TABLES",
            )
        },
        |selected, head| visible(selected, &acl, head),
    )
}

fn visible(
    selected: &mut Selected<'_, '_>,
    acl: &ScopePrivileges<'_>,
    head: &MaterializationHead,
) -> io::Result<bool> {
    let name = &head.id.name;
    // Exact name grants alone cannot be transferred to a replacement generation.
    if !["SELECT", "SHOW_TABLES"]
        .iter()
        .all(|p| iceberg::covers_tables(acl, &name.catalog, Some(&name.schema), p))
    {
        return Ok(false);
    }
    let Some(catalog) = checked_acl_catalog(selected, Some(&name.catalog))? else {
        return Ok(false);
    };
    if catalog.incarnation != head.id.catalog_incarnation
        || !iceberg::serving(&catalog, &name.tenant)
    {
        return Ok(false);
    }
    for source in &head.sources {
        if iceberg::target::verified_target(selected, source, acl, false)?.is_none() {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

/// Exact current private physical publication for a verified original logical owner.
fn physical(selected:&mut Selected<'_, '_>,query:&PublicationQuery,acl:&ScopePrivileges<'_>,
    target:&MetaScopeRoute,now:InstantValue,through:InstantValue,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<PublicationRead>>{
    use meta_protocol::{managed::{format::{ManagedFormat,NativeNameIndex},iceberg::IcebergInputProvenance},
        source::materialization::{PhysicalObservation,ReaderGeneration,Attempt,capture_key,head_key}};
    let Some(wanted)=&query.physical else {return Ok(None);};
    let g=selected.generation;
    let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&wanted.name.catalog).map_err(err)?)?
        else {return Ok(None);};
    let key=head_key(g,&catalog.incarnation,&wanted.name).map_err(err)?;
    let Some((at,Cell::Declared(row)))=selected.table_cell(key)? else {return Ok(None);};
    if row.identity.subject.tenant!=query.tenant || row.identity.subject.principal!=query.principal
        || row.identity.name!=wanted.name
        || !crate::source::apply::materialization::visible(selected,&row.identity,acl,"SELECT")? {
        return Ok(None);
    }
    let Some(active)=&row.active else {return Ok(None);};
    if active.id!=wanted.generation {return Ok(None);}
    let key=capture_key(g,&active.id).map_err(err)?;
    let Some((cut,Cell::Capture(capture)))=selected.table_cell(key)? else {return Ok(None);};
    if cut>at || !capture.matches(&row,cut) {return Ok(None);}
    let Some(SourceCell::ManagedIcebergTable(table))=selected.source(capture.table_key(g).map_err(err)?)?
        else {return Ok(None);};
    let key=published::source_head_identity_key(g,&table.table_identity(),&table.catalog_incarnation).map_err(err)?;
    let Some(SourceCell::IcebergHead(head))=selected.source(key)? else {return Ok(None);};
    let generation=ReaderGeneration::select(&capture,&table,&head).map_err(err)?;
    if head.identity.require_catalog_projection(ManagedFormat::Iceberg,&catalog).is_err() {return Ok(None);}
    for index in NativeNameIndex::for_head(&head.identity,ManagedFormat::Iceberg).map_err(err)? {
        if selected.source(published::native_name_index_key(g,&index).map_err(err)?)?
            !=Some(SourceCell::NativeNameIndex(index)){return Ok(None);}
    }
    let IcebergInputProvenance::NativeMembershipEvidence{canonical,namespace,digest}
        =IcebergInputProvenance::selected_native(&head,true).map_err(err)? else {return Ok(None);};
    let Some(policy)=crate::source::apply::native_origin::current_for_identity(selected,target,now,provider,&head.identity)?
        else {return Ok(None);};
    if policy.body.namespace(policy.original.clone()).map_err(err)?!=*namespace {return Ok(None);}
    let attempt=Attempt::selected_origin(&capture.refresh,capture.accepted_at,Some(capture.published_at),
        capture.history_origin);
    if selected.table_cell::<Cell>(attempt.key(g).map_err(err)?)?!=Some((cut,Cell::Attempt(Box::new(attempt.clone())))) {
        return Ok(None);
    }
    let Some((revision,Cell::Clock(tenant)))=selected.table_cell(clock_key(g,&query.tenant).map_err(err)?)?
        else {return Ok(None);};
    if tenant!=query.tenant || revision<at || revision<query.minimum_publication_revision || selected.exhausted {
        return Ok(None);
    }
    let Some(schedule)=crate::source::apply::materialization::schedule(selected,&row)
        .map_err(|_|err("selected physical schedule applies to another declaration"))? else{return Ok(None);};
    if selected.exhausted {return Ok(None);}
    Ok(Some(PublicationRead{
        interval:None,physical:Some(PhysicalObservation{
            base_generation: capture.refresh.interval.as_ref().map(|interval| interval.base_generation),
            generation,canonical_membership:canonical,membership_sha256:digest,
            physical_root:table.location,metadata_uri:table.metadata_location,attempt:attempt.fact,schedule}),
        retained:None,reader:None,reader_location:None,refreshes:vec![],dependencies:vec![],gc:vec![],valid_through:through,revision,
        declarations:vec![],rows:vec![],
    }))
}

/// Exact historical original source holds and terminal release receipt. Unlike
/// current physical publication this never authorizes reopening old native data.
fn retained(selected:&mut Selected<'_, '_>,query:&PublicationQuery,acl:&ScopePrivileges<'_>,now:InstantValue,through:InstantValue)
    ->io::Result<Option<PublicationRead>>{
    use meta_protocol::source::materialization::{capture_key,head_key,retained_source_prefix,Attempt,RetainedObservation,RetainedRole};
    let Some(wanted)=&query.retained else{return Ok(None)};
    let g=selected.generation;
    let Some(CatalogCell::Current(catalog))=selected.catalog(catalog::catalog_current_key(g,&wanted.name.catalog).map_err(err)?)? else{return Ok(None)};
    let Some((at,Cell::Declared(row)))=selected.table_cell(head_key(g,&catalog.incarnation,&wanted.name).map_err(err)?)? else{return Ok(None)};
    if row.identity.name!=wanted.name || row.identity.subject.tenant!=query.tenant || row.identity.subject.principal!=query.principal
        || !crate::source::apply::materialization::visible(selected,&row.identity,acl,"SELECT")?
        || row.active.is_none(){return Ok(None)}
    let Some((cut,Cell::Capture(capture)))=selected.table_cell(capture_key(g,&wanted.generation).map_err(err)?)? else{return Ok(None)};
    if cut>at||capture.applied.index!=cut||capture.refresh.generation()!=wanted.generation
        || capture.declaration.identity!=row.identity||capture.refresh.request.identity!=row.identity {return Ok(None)}
    let Some(seal)=capture.retained_target_sha256 else{return Ok(None)};
    let Some(origin)=capture.history_origin else{return Ok(None)};
    let attempt=Attempt::selected_origin(&capture.refresh,capture.accepted_at,Some(capture.published_at),capture.history_origin);
    if selected.table_cell::<Cell>(attempt.key(g).map_err(err)?)?!=Some((cut,Cell::Attempt(Box::new(attempt.clone())))){return Ok(None)}
    let interval = capture.refresh.interval.as_ref();
    let mut sources = Vec::with_capacity(if interval.is_some() { 3 } else { 1 });
    let mut source_revision = None;
    for role in [RetainedRole::Target,RetainedRole::Before,RetainedRole::BasePhysical] {
        let mut key=retained_source_prefix(g,&capture.refresh.request.owner.execution_id).map_err(err)?;key.push(role as u8);
        let entry=selected.table_cell::<Cell>(key)?;
        if role != RetainedRole::Target && interval.is_none() {
            if entry.is_some() { return Ok(None); }
            continue;
        }
        let Some((at,Cell::RetainedSource(source)))=entry else{return Ok(None)};
        let req=&capture.refresh.request;
        // Release and the three reverse-index deletions share one committed revision.
        if source_revision.replace(at).is_some_and(|revision| revision != at)
            || source.role != role || source.owner != req.owner || source.acceptance != req.acceptance
            || source.subject != req.identity.subject || source.incarnation != req.identity.incarnation
            || source.definition_revision != origin.definition_revision
            || source.held_at.index >= cut || !source.held_at.at_or_before(capture.applied)
        {
            return Ok(None);
        }
        if role == RetainedRole::Target
            && (source.original_digest().map_err(err)? != seal || !source.matches_refresh(&capture.refresh))
        {
            return Ok(None);
        }
        let hold=source.hold().map_err(err)?;
        let reverse=selected.table_cell::<Cell>(hold.key(g).map_err(err)?)?;
        if let Some(released)=&source.released {
            if reverse.is_some() || at <= released.terminal_revision || released.settled_at > now
                || released.execution_id != req.owner.execution_id || released.settled_at < capture.published_at
            {
                return Ok(None);
            }
        } else if reverse!=Some((source.held_at.index,Cell::RetainedHold(Box::new(hold))))||at!=source.held_at.index {return Ok(None)}
        sources.push(*source);
    }
    if interval.is_some() && !published_interval_matches(selected, &capture, &sources)? {
        return Ok(None);
    }
    let Some((revision,Cell::Clock(tenant)))=selected.table_cell(clock_key(g,&query.tenant).map_err(err)?)? else{return Ok(None)};
    if tenant!=query.tenant||revision<at||revision<query.minimum_publication_revision||selected.exhausted||through<=now{return Ok(None)}
    Ok(Some(PublicationRead{interval:None,physical:None,retained:Some(RetainedObservation{generation:wanted.generation,incarnation:row.identity.incarnation,
        base_generation: interval.map(|value| value.base_generation),
        attempt:attempt.fact,sources}),reader:None,reader_location:None,refreshes:vec![],dependencies:vec![],gc:vec![],valid_through:through,revision,declarations:vec![],rows:vec![]}))
}

/// Check the committed preparation and its immediate predecessor. A historical
/// read cannot use the live preparation path: the query may already be drained
/// and its source may have advanced again. No current table name is re-resolved.
fn published_interval_matches(
    selected: &mut Selected<'_, '_>,
    capture: &meta_protocol::source::materialization::Capture,
    sources: &[meta_protocol::source::materialization::RetainedSourceUse],
) -> io::Result<bool> {
    use meta_protocol::source::materialization::{
        capture_key, interval_preparation_key, retained_source_prefix, RetainedRole, CANDIDATE_SCHEMA,
    };
    use sha2::{Digest, Sha256};

    let [target, before, physical] = sources else { return Ok(false) };
    let Some(interval) = &capture.refresh.interval else { return Ok(false) };
    let g = selected.generation;
    let key = interval_preparation_key(g, &capture.refresh.request.owner.execution_id).map_err(err)?;
    let Some((at, Cell::IntervalPreparation(prepared))) = selected.table_cell::<Cell>(key)? else {
        return Ok(false);
    };
    let Some(consumed) = prepared.consumed_at else { return Ok(false) };
    if at != consumed.index || at >= capture.applied.index || !consumed.at_or_before(capture.applied)
        || capture.retained_interval_sha256 != Some(prepared.roster_sha256)
        || !prepared.original.matches_seed(&capture.refresh.seed())
        || prepared.require_roles(target, before, physical).is_err()
    {
        return Ok(false);
    }

    let key = capture_key(g, &interval.base_generation).map_err(err)?;
    let Some((base_at, Cell::Capture(base))) = selected.table_cell::<Cell>(key)? else {
        return Ok(false);
    };
    let identity = &base.declaration.identity;
    if base_at >= target.held_at.index || !base.applied.at_or_before(target.held_at)
        || !base.matches(&capture.declaration, base_at)
        || base.refresh.generation() != interval.base_generation
        || base.refresh.definition_sha256 != capture.refresh.definition_sha256
        || base.retained_target_sha256 != Some(interval.before_retained_use_sha256)
        || physical.source.tenant != identity.name.tenant
        || physical.source.catalog != identity.name.catalog
        || physical.source.catalog_incarnation != identity.catalog_incarnation
        || physical.catalog_revision != identity.catalog_revision
        || physical.source.schema != CANDIDATE_SCHEMA
        || physical.source.table_uuid != base.table_uuid || physical.head_revision != base.head_revision
        || physical.source.table != base.refresh.candidate()
        || physical.root != base.refresh.prepared.location
        || Sha256::digest(physical.metadata_uri.as_bytes())[..] != base.metadata_location_sha256
    {
        return Ok(false);
    }
    let mut key = retained_source_prefix(g, &base.refresh.request.owner.execution_id).map_err(err)?;
    key.push(RetainedRole::Target as u8);
    let Some((_, Cell::RetainedSource(previous))) = selected.table_cell::<Cell>(key)? else {
        return Ok(false);
    };
    Ok(previous.role == RetainedRole::Target
        && previous.owner == base.refresh.request.owner
        && previous.acceptance == base.refresh.request.acceptance
        && previous.subject == identity.subject && previous.incarnation == identity.incarnation
        && previous.original_digest().map_err(err)? == interval.before_retained_use_sha256
        && previous.matches_refresh(&base.refresh)
        && previous.definition_revision == before.definition_revision
        && previous.source == before.source && previous.catalog_revision == before.catalog_revision
        && previous.root == before.root && previous.metadata_uri == before.metadata_uri
        && previous.metadata == before.metadata && previous.proof == before.proof
        && previous.snapshot == before.snapshot && previous.head_sha256 == before.head_sha256
        && previous.head_revision == before.head_revision && before.head_revision < target.head_revision)
}

/// Derive transitive history only from actual direct links selected under the
/// same ACL-filtered directory, with direct precedence and bounded expansion.
fn dependency_history(selected:&mut Selected<'_, '_>,downstream:&Declaration,visible:&[PublishedDeclaration])
    ->io::Result<Option<Vec<meta_protocol::source::materialization::history::DependencyHistory>>>{
    use meta_protocol::source::materialization::{history::{DependencyHistory,DependencyKind},LogicalDependency};
    let id=&downstream.identity;
    let Some(schedule)=crate::source::apply::materialization::schedule(selected,downstream).map_err(|_|err("dependency schedule mismatch"))? else{return Ok(None)};
    let root=LogicalDependency{name:id.name.clone(),catalog_incarnation:id.catalog_incarnation.clone(),incarnation:id.incarnation}.original();
    let mut pending=vec![(downstream,0usize)];
    let mut expanded=std::collections::BTreeSet::new();
    let mut edges=std::collections::BTreeMap::<[u8;16],DependencyHistory>::new();
    while let Some((current,depth))=pending.pop(){
        if depth>=64{return Ok(None)}
        if !expanded.insert(current.identity.incarnation){continue}
        for source in current.identity.sources.iter().filter_map(|v|v.logical()){
            let Some((_,link))=crate::source::apply::dependency::direct(selected,&current.identity,source)? else{return Ok(None)};
            if source.incarnation==id.incarnation{return Ok(None)}
            let Some(upstream)=visible.iter().find(|v|v.definition.identity.incarnation==source.incarnation
                &&v.definition.identity.name==source.name&&v.definition.identity.catalog_incarnation==source.catalog_incarnation) else{return Ok(None)};
            let Some(upstream_schedule)=crate::source::apply::materialization::schedule(selected,&upstream.definition).map_err(|_|err("upstream schedule mismatch"))? else{return Ok(None)};
            if upstream_schedule.definition_revision!=link.upstream_definition_revision{return Ok(None)}
            let kind=if depth==0{DependencyKind::Direct}else{DependencyKind::Indirect};
            let entry=DependencyHistory{downstream:root.clone(),downstream_definition_revision:schedule.definition_revision,upstream:source.original(),kind};
            if !edges.contains_key(&source.incarnation)||depth==0{edges.insert(source.incarnation,entry);}
            pending.push((&upstream.definition,depth+1));
        }
        if selected.exhausted||expanded.len()>MAX_HEADS||edges.len()>MAX_HEADS{return Ok(None)}
    }
    Ok(Some(edges.into_values().collect()))
}

fn directory(
    selected: &mut Selected<'_, '_>,
    query: &PublicationQuery,
    now: InstantValue,
    valid_through: InstantValue,
    mut declaration_visible: impl FnMut(&mut Selected<'_, '_>, &Declaration) -> io::Result<bool>,
    mut accessible: impl FnMut(&mut Selected<'_, '_>, &MaterializationHead) -> io::Result<bool>,
) -> io::Result<Option<PublicationRead>> {
    let generation = selected.generation;
    let revision = match selected.table_cell(clock_key(generation, &query.tenant).map_err(err)?)? {
        None => 0,
        Some((at, Cell::Clock(_))) => at,
        Some(_) => return Err(err("materialization clock changed kind")),
    };
    if selected.exhausted || revision < query.minimum_publication_revision {
        return Ok(None);
    }
    let prefix = heads_prefix(generation, &query.tenant).map_err(err)?;
    let mut declarations = Vec::new();
    let mut rows = Vec::new();
    let complete = selected.table_range::<Cell>(&prefix, MAX_HEADS, |selected, page| {
        let mut heads = Vec::with_capacity(page.rows.len());
        for (at, cell) in page.rows {
            if let Cell::Declared(row) = cell {
                if at > revision || row.updated > now {
                    return Err(err("declaration ahead of directory"));
                }
                if row.identity.subject.principal == query.principal
                    && row.identity.subject.tenant == query.tenant
                    && declaration_visible(selected, &row)?
                {
                    let commit = if let Some(active)=&row.active {
                        let key=meta_protocol::source::materialization::capture_key(generation,&active.id).map_err(err)?;
                        let Some((cut,Cell::Capture(capture)))=selected.table_cell(key)? else {
                            return Err(err("active generation is missing"));
                        };
                        if cut>at || !capture.matches(&row,cut) {
                            return Err(err("generation capture mismatch"));
                        }
                        let physical=capture.table_key(generation).map_err(err)?;
                        if !matches!(selected.source(physical)?,Some(SourceCell::ManagedIcebergTable(native)) if capture.matches_table(&native)) {
                            return Err(err("generation has no native table"));
                        }
                        let attempt=meta_protocol::source::materialization::Attempt::selected_origin(
                            &capture.refresh,capture.accepted_at,Some(capture.published_at),capture.history_origin);
                        if selected.table_cell::<Cell>(attempt.key(generation).map_err(err)?)?
                            !=Some((cut,Cell::Attempt(Box::new(attempt.clone())))){
                            return Err(err("generation missing its original accepted refresh attempt"));
                        }
                        Some(PublishedCommit {
                            table_uuid: capture.table_uuid,
                            fingerprint: capture.commit_fingerprint,
                            metadata_location_sha256: capture.metadata_location_sha256,
                            source_heads: capture.refresh.source_heads,
                            refresh_kind:attempt.fact.kind,
                            definition_cut_revision:attempt.fact.definition_revision,
                        })
                    } else {
                        None
                    };
                    let Some(schedule)=crate::source::apply::materialization::schedule(selected,&row)
                        .map_err(|_|err("selected schedule differs from declaration"))? else{
                        return Err(err("original materialization schedule missing"));
                    };
                    declarations.push(PublishedDeclaration { definition: *row, commit, schedule });
                }
                continue;
            }
            let Cell::Head(head) = cell else {
                return Err(err("materialization head changed kind"));
            };
            if at > revision || head.published_at > now {
                return Err(err("materialization head ahead of directory"));
            }
            let key = head.id.generation_key(generation).map_err(err)?;
            heads.push(((at, head), key));
        }
        let Some(indexes) = selected.table_index_batch::<Cell, _>(heads)? else { return Ok(()); };
        for ((at, head), index) in indexes {
            if !matches!(index.as_deref(), Some((r, Cell::Generation(id))) if *r == at && id == &head.id) {
                return Err(err("materialization generation index mismatch"));
            }
            if accessible(selected, &head)? { rows.push(*head); }
            if selected.exhausted { break; }
        }
        Ok(())
    })?;
    if !complete || selected.exhausted {
        return Ok(None);
    }
    let mut refreshes = Vec::new();
    let mut gc = Vec::new();
    let mut dependencies=Vec::new();
    if let Some(history) = &query.history {
        use meta_protocol::source::materialization::{
            history::selection::{HistoryScope, HistoryWindow},
            Attempt, Deferral, HistoryKind,
        };
        if rows.iter().any(|h| {
            history
                .object
                .as_ref()
                .is_none_or(|object| object == &h.id.name)
        }) {
            return Ok(None);
        }
        let mut found = false;
        let selected_dependency=if history.kind==HistoryKind::Dependencies {
            history.object.as_ref().map(|name|declarations.iter().find(|v|v.definition.identity.name==*name)
                .map(|v|v.definition.identity.incarnation)).flatten()
        }else{None};
        if history.kind==HistoryKind::Dependencies&&history.object.is_some()&&selected_dependency.is_none(){return Ok(None)}
        for row in declarations.iter().map(|d| &d.definition) {
            let id = &row.identity;
            if history.kind==HistoryKind::Dependencies {
                let Some(mut selected_edges)=dependency_history(selected,row,&declarations)? else{return Ok(None)};
                selected_edges.retain(|edge|selected_dependency.is_none_or(|incarnation|
                    edge.downstream.incarnation==incarnation||edge.upstream.incarnation==incarnation));
                dependencies.append(&mut selected_edges);
                found=true;
                continue;
            }
            if history.object.as_ref().is_some_and(|object| object != &id.name) {continue;}
            if found && history.object.is_some() {return Err(err("ambiguous materialization name"));}
            found = true;
            let prefix = match history.kind {
                HistoryKind::Refresh => Attempt::prefix(generation, &query.tenant, id.incarnation),
                HistoryKind::Gc => Deferral::prefix(generation, &query.tenant, id.incarnation),
                HistoryKind::Dependencies=>return Err(err("dependency history must use its original edge")),
            }
            .map_err(err)?;
            let mut count = 0;
            let complete = selected.table_range::<Cell>(&prefix, history.limit, |selected, page| {
                for (at, cell) in page.rows {
                    let (object, time) = match (&cell, history.kind) {
                        (Cell::Attempt(attempt), HistoryKind::Refresh)
                            if attempt.fact.requesting == query.principal
                                && attempt.fact.definer == id.subject.principal =>
                        {
                            (&attempt.fact.object, attempt.fact.time)
                        }
                        (Cell::Deferral(entry), HistoryKind::Gc)
                            if entry.successor.is_some()
                                && row.active.as_ref().is_some_and(|active| {
                                    active.id != entry.fact.generation_id
                                        && active.revision >= at
                                        && active.published_at >= entry.fact.time.created
                                }) =>
                        {
                            (&entry.fact.object, entry.fact.time)
                        }
                        _ => return Err(err("history index has incompatible type or owner")),
                    };
                    if at > revision
                        || object.name != id.name
                        || object.catalog_incarnation != id.catalog_incarnation
                        || object.incarnation != id.incarnation
                        || time.created < row.created
                        || time.updated > now
                    {
                        return Err(err("history does not match selected declaration"));
                    }
                    match cell {
                        Cell::Attempt(attempt) => refreshes.push(attempt.fact),
                        Cell::Deferral(mut entry) => {
                            apply::materialization_gc::project(selected, &mut entry, at, now)?;
                            gc.push(entry.fact);
                        }
                        _ => return Err(err("changed history kind")),
                    }
                    count += 1;
                }
                Ok(())
            })?;
            // Each prefix is already newest first. Its first N rows contain every
            // possible contributor to the global newest N. Exhaustion is never EOF.
            if selected.exhausted || !complete && count != history.limit {
                return Ok(None);
            }
        }
        if !found && history.object.is_some() {
            return Ok(None);
        }
        let scope = HistoryScope::tenant(query.tenant.clone()).map_err(err)?;
        let window = HistoryWindow::new(scope, history.limit).map_err(err)?;
        match history.kind {
            HistoryKind::Refresh => refreshes = window.refresh(refreshes).map_err(err)?,
            HistoryKind::Gc => gc = window.gc(gc).map_err(err)?,
            HistoryKind::Dependencies=>{
                dependencies.sort_by(meta_protocol::source::materialization::history::selection::dependency_order);
                dependencies.truncate(history.limit);
            }
        }
    }
    Ok(Some(PublicationRead {
        interval:None,physical:None,retained:None,
        reader: None,
        reader_location: None,
        valid_through,
        revision,
        declarations,
        rows,
        refreshes,dependencies,
        gc,
    }))
}

#[cfg(test)]
mod tests;

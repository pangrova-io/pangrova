// SPDX-License-Identifier: Apache-2.0
//! A planner sees exact metadata only. The independent Worker must repeat the same ACL cut and task authorization before DATA.
use super::*;
use meta_protocol::source::lance::scalar_read::{self, Decision, Index, Owner};
use meta_protocol::source::transport::SourceTransportActor;

/// An unforgeable-in-source capability. No raw/query-only endpoint may construct this token.
pub(in crate::source::apply) struct ScalarCut<'a>(&'a published::SourceHead);
impl ScalarCut<'_> { pub(in crate::source::apply) fn head(&self)->&published::SourceHead{self.0} }

/// Shared by a foreground selection and its already-admitted physical task. Quality child ownership is checked separately.
pub(in crate::source) fn full_select(s:&mut Selected<'_, '_>, principal:&str, revision:u64, source:&published::SourceIdentity)
    ->io::Result<bool>{
    let table=&source.table;
    if s.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(revision))
        || !read::semantic::visible_catalog(s,&table.tenant,&table.catalog)? {return Ok(false);}
    let Some(acl)=load_acl(s,&table.tenant,principal)? else{return Ok(false);};
    let refs=acl.refs();
    if acl.view(&refs).require_scope_privilege(principal,&table.tenant,&table.catalog,Some(&table.schema),
                Some(&table.table),"SELECT").is_err() || acl.grants.iter().flat_map(|role|&role.grants).any(|grant|
            grant.column.as_deref().is_some_and(|col|col!="*") && [&grant.catalog,&grant.schema,&grant.table].into_iter()
                .zip([&table.catalog,&table.schema,&table.table]).all(|(scope,name)|scope.as_ref().is_none_or(|v|v=="*"||v==name))) {return Ok(false);}
    for policy in [AclIdentity::LanceProtectedRead(table.clone(),source.deployment_incarnation.clone()),
        AclIdentity::PaimonRead(table.clone(),principal.into()),AclIdentity::GeneratedWrite(table.clone(),principal.into()),
        AclIdentity::IcebergRead(table.tenant.clone(),source.table_uuid().map_err(err)?,principal.into())] {
        if s.acl(policy)?.is_some(){return Ok(false);}
    }
    Ok(!s.exhausted)
}

pub(in crate::source) fn committed(s:&mut Selected<'_, '_>, current:&published::SourceHead, declaration:&Declaration,
    requested:u64)->io::Result<Option<published::SourceHead>>{
    let src=&current.source;
    let version=if requested==0{current.version}else{requested};
    if current.ordinary.is_none() || current.accepted.is_some() || !src.dataset_uri.starts_with("s3://")
        || !(1..=256).contains(&version) || version>current.version || declaration.source!=*src
        || declaration.schema_sha256!=current.schema_sha256 {return Ok(None);}
    super::version::committed(s, current, version)
}

/// The OSS reader borrows the live SQL anchor. No persistent grant survives its terminal
/// transition. The request may neither follow a later index nor reopen a prior version.
struct Indexed {
    pin: Vec<u8>,
    files: Vec<meta_protocol::object::ImmutableObjectRef>,
    index: Index,
}

fn indexed(
    s: &mut Selected<'_, '_>,
    owner: &Owner,
    principal: &str,
    revision: u64,
    head: &published::SourceHead,
    declaration: &Declaration,
) -> io::Result<Option<Indexed>> {
    if !head.source.dataset_uri.starts_with("oss://")
        || !(2..=256).contains(&head.version)
        || (owner.version != 0 && owner.version != head.version)
        || head.accepted.is_some() || head.ordinary.is_none() || head.rows == 0
        || head.source != declaration.source || declaration.schema_sha256 != head.schema_sha256
    {
        return Ok(None);
    }
    let Some((frozen, admission)) = s.admission_record(owner.query.as_bytes())? else {
        return Ok(None);
    };
    let key = published::source_head_key(s.generation, &head.source).map_err(err)?;
    let Some((published, SourceCell::Head(current))) = s.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    if current != *head || published > frozen || admission.owner.principal != principal
        || admission.owner.tenant != head.source.table.tenant
    {
        return Ok(None);
    }
    let Some((index, files)) = lance_ordinary_slot::accepted_btree_members(
        s, &ScalarCut(head), principal, revision,
    )? else { return Ok(None); };
    let pin = scalar_read::selection(owner, principal, revision, declaration, head, Some(&index))
        .map_err(err)?;
    Ok((!s.exhausted).then_some(Indexed { pin, files, index }))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn planning(s:&mut Selected<'_, '_>,q:&Query,owner:&Owner,head:published::SourceHead,decl:Declaration,
    policy:Option<AclCell>,until:InstantValue,now:InstantValue,target:&MetaScopeRoute,transport:&SourceTransportActor,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<Observation>> {
    if !owner.valid() || q.scalar.as_ref()!=Some(owner) {return Ok(None);}
    let Some(admitted)=s.admission(owner.query.as_bytes())? else{return Ok(None);};
    if admitted.owner.tenant!=q.table.tenant || admitted.owner.principal!=q.principal || admitted.expires_at<=now
        || !matches!(admitted.origin,meta_protocol::source::query::QueryOrigin::Session{..}|meta_protocol::source::query::QueryOrigin::Ordinary)
        || s.subject(owner.query.as_bytes())?.is_some() {return Ok(None);}
    let Some((issuer,accepted))=journal::accepted_foreground_original(s,&owner.query,&admitted)? else{return Ok(None);};
    if accepted!=owner.accepted || issuer.owner_id!=q.coordinator || issuer.owner_incarnation!=q.incarnation
        || issuer.coordinator_certificate_sha256!=transport.certificate_sha256 || issuer.coordinator_enrollment_revision!=transport.enrollment_revision {
        return Ok(None);
    }
    let Some(lease)=s.ddl_owner(&issuer,target,now)? else{return Ok(None);};
    if lease.anchor.query_tenant.as_deref()!=Some(&q.table.tenant) || lease.anchor.coordinator_work.is_some()
        || !journal::permits_ddl_statement(s,&issuer,accepted,&admitted,now,provider)? {return Ok(None);}
    let expiry=until.min(admitted.expires_at).min(lease.member_expires_at).min(lease.anchor.anchor.expires_at);
    let mut data = Vec::new();
    let (decision, selected)=match policy {
        Some(AclCell::LanceProtectedRead(p)) if p.source==head.source && p.schema_sha256==decl.schema_sha256
                && p.declaration_sha256==decl.declaration_sha256 && p.expected_authorization_revision<q.authorization_revision
                && head.version>0 && owner.version<=head.version =>(Decision::Protected(p.digest().map_err(err)?),head),
        Some(_)=>return Ok(None),
        None if head.source.dataset_uri.starts_with("oss://") => {
            if !full_select(s, &q.principal, q.authorization_revision, &head.source)? {
                return Ok(None);
            }
            let Some(evidence) = indexed(s, owner, &q.principal, q.authorization_revision, &head, &decl)?
            else { return Ok(None); };
            data = evidence.files;
            (Decision::Indexed(evidence.pin), head)
        }
        None=>{
            if !full_select(s,&q.principal,q.authorization_revision,&head.source)? {return Ok(None);}
            let Some(pinned)=committed(s,&head,&decl,owner.version)? else{return Ok(None);};
            let pin=meta_protocol::source::lance::scalar_read::pin(owner,&q.principal,q.authorization_revision,&decl,&pinned).map_err(err)?;
            (Decision::Ordinary(pin),pinned)
        }
    };
    if s.exhausted{return Ok(None);}
    Ok(Some(Observation{scalar:Some(decision),quality:None,sql_release:None,blob_audit:None,custody_counts:None,protected_policy:None,
        positive_blob:None,data,declaration:decl,head:selected,valid_through:expiry}))
}

/// Only the already verified ordinary SELECT dispatch can reach this; not routed from any catalog/maintenance RPC.
#[allow(clippy::too_many_arguments)]
pub(in crate::source) fn worker(s:&mut Selected<'_, '_>, task:&meta_protocol::source::lance::scalar_read::Task,
    owner:&published::DdlExecutionOwner,admitted:&meta_protocol::source::query::OriginalQueryAdmission,
    principal:&str,accepted:[u8;32],route:&MetaScopeRoute,now:InstantValue,
    crypto:&rustls::crypto::CryptoProvider)->io::Result<Option<Vec<u8>>> {
    let src=&task.source;let t=&src.table;let id=src.table_uuid().map_err(err)?;
    if route.scope_id!=meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
        || admitted.owner.principal!=principal || admitted.owner.tenant!=t.tenant || admitted.expires_at<=now
        || !matches!(admitted.origin,meta_protocol::source::query::QueryOrigin::Ordinary|meta_protocol::source::query::QueryOrigin::Session{..})
        || s.subject(owner.execution_id.as_bytes())?.is_some() || !journal::permits_ddl_statement(s,owner,accepted,admitted,now,crypto)?
        || !full_select(s,principal,task.revision,src)?{return Ok(None);}
    let Some(CatalogCell::Current(cat))=s.catalog(catalog::catalog_current_key(s.generation,&t.catalog).map_err(err)?)? else{return Ok(None);};
    let Some(SourceCell::Head(current))=s.source(published::source_head_identity_key(s.generation,t,&src.deployment_incarnation).map_err(err)?)? else{return Ok(None);};
    let Some(SourceCell::LanceDeclaration(row))=s.source(lance::declaration_key(s.generation,id).map_err(err)?)? else{return Ok(None);};
    let Slot::Document(decl)=*row else{return Ok(None);};let physical=Slot::Physical(src.clone());
    if current.source!=*src || cat.require_lance_source(t,&src.deployment_incarnation,src.deployment_revision,&src.dataset_uri).is_err()
        || s.source(physical.key(s.generation).map_err(err)?)?!=Some(SourceCell::LanceDeclaration(Box::new(physical))) {return Ok(None);}
    let q=Owner{query:owner.execution_id.clone(),accepted,version:task.version};
    if task.indexed() {
        let Some(evidence) = indexed(s, &q, principal, task.revision, &current, &decl)?
        else { return Ok(None); };
        if meta_common::digest::sha256(&evidence.pin) != task.pin { return Ok(None); }
        return Ok(task.worker_selection(&current, &evidence.files, Some(&evidence.index)).ok());
    }
    let Some(h)=committed(s,&current,&decl,task.version)? else{return Ok(None);};
    let raw=meta_protocol::source::lance::scalar_read::pin(&q,principal,task.revision,&decl,&h).map_err(err)?;
    if meta_common::digest::sha256(&raw)!=task.pin {return Ok(None);}
    let Some(files)=lance_ordinary_slot::accepted_scalar_members(s,&ScalarCut(&h))? else{return Ok(None);};
    if s.exhausted {return Ok(None);}Ok(task.worker(&h,&files).ok())
}


/// For a separately verified borrowed rule pin only. Reuses the identical native
/// publication/immutable member checks, never the ordinary foreground expiry.
pub(in crate::source::apply) fn quality_members(s:&mut Selected<'_, '_>,
    pin:&meta_protocol::source::lance::quality_read::Pin,d:&Declaration,h:&published::SourceHead)
    ->io::Result<Option<Vec<meta_protocol::object::ImmutableObjectRef>>>{
    if meta_protocol::source::lance::quality_read::Original::selected(&pin.intent,d,h).ok().as_ref()!=Some(&pin.original){
        return Ok(None);
    }
    lance_ordinary_slot::accepted_scalar_members(s,&ScalarCut(h))
}

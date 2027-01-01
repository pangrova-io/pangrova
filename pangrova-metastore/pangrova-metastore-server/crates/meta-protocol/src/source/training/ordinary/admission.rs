// SPDX-License-Identifier: Apache-2.0
//! Read only the exact, canonical public Dataset lease. Generated/export/Blob purposes are not this admission.
use super::{Read, Hash};
use crate::source::training::{Lease,Row};
use serde::{Deserialize,Serialize};

#[derive(Serialize,Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
struct Id {tenant_id:String,catalog_name:String,schema_name:String,dataset_name:String}
#[derive(Serialize,Deserialize)] #[serde(deny_unknown_fields)]
struct Key {id:Id,version:u64}
#[derive(Serialize,Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
struct Derived {subject_sha256:String,revision:u64,generation:u64}
#[derive(Serialize,Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
struct Admission {key:Key,manifest:String,principal:String,read_id:String,start:Option<u64>,stop:Option<u64>,
    columns:Vec<String>,worker_id:Option<String>,worker_incarnation:Option<String>,owner_id:String,
    owner_incarnation:String,fence:u64,expires:String,strategy:String,derived:Option<Derived>,generation:Option<String>,state:String}
#[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
struct Ancestry {revision:u64,subject_sha256:String,generation:u64,input_pages:u64,predecessor_pages:u64,
    input_checked:u64,predecessor_checked:u64,managed_input_page:i64}
#[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
struct Published{manifest_sha256:String,source_read_identity:String,published_at:String}
#[derive(Deserialize)]
struct Ledger{snapshot:Option<Published>,derived:Option<Ancestry>}

pub struct Projection { pub columns:Vec<String>, pub verify_inline_edges:bool }

/// Positive proof of the existing small inline Dataset release: not merely the absence of a paged witness.
pub fn inline_original(row:&Row)->bool {
    let Some(release)=row.control.publication.as_ref() else{return false};
    if row.control.stage!=1 || release.release==[0;32] {return false}
    let Ok(doc)=serde_json::from_slice::<serde_json::Value>(&row.control.records) else{return false};
    let Some(paged)=doc.get("paged") else{return false};
    let Some(media)=doc.get("media") else{return false};
    paged.get("root").is_some_and(|v|v.is_null())
        && ["declarations","proofs","slices","coveredBuckets"].iter().all(|k|paged.get(*k).and_then(|v|v.as_array()).is_some_and(Vec::is_empty))
        && paged.get("scanned").and_then(|v|v.as_u64())==Some(0)
        && media.get("members").and_then(|v|v.as_array()).is_some_and(|m|!m.is_empty()&&m.len()<=256)
        && media.get("definitionSha256").and_then(|v|v.as_str()).is_some_and(|v|v.len()==64)
}

pub fn exact_columns(row:&Row,lease:&Lease,requested:&Read,authorization_revision:u64)->Option<Projection>{
    if row.id!=requested.dataset||row.control.stage!=1||lease.id!=requested.execution || lease.identity!=requested.lease
        || !matches!(lease.status,0|1) || !lease.worker.is_empty() || !lease.worker_incarnation.is_empty()
        || lease.request.is_empty() || lease.request.len()>32768 || meta_common::digest::sha256(&lease.request)!=lease.identity{return None}
    let a:Admission=serde_json::from_slice(&lease.request).ok()?;
    // Private-purpose or substituted/duplicate/trailing/unknown fields do not survive the original encoding.
    if serde_json::to_vec(&a).ok()?.as_slice()!=lease.request.as_slice(){return None}
    let ledger:Ledger=serde_json::from_slice(&row.control.records).ok()?;
    let p=ledger.snapshot?;
    let hex=|id:Hash| id.iter().map(|b|format!("{b:02x}")).collect::<String>();
    if a.key.id.tenant_id!=row.id.tenant||a.key.id.catalog_name!=row.id.catalog||a.key.id.schema_name!=row.id.schema
        ||a.key.id.dataset_name!=row.id.dataset||a.key.version!=row.id.version||a.read_id!=lease.id||a.principal!=lease.principal
        ||a.owner_id!=lease.owner||a.owner_incarnation!=lease.incarnation||a.fence!=lease.fence
        ||crate::source::lance::dataset_blob::utc_millis(&a.expires)!=Some(lease.expires)
        || a.state!="PREPARING"||a.strategy!="SNAPSHOT"||a.start.is_some()||a.stop.is_some()||a.worker_id.is_some()
        ||a.worker_incarnation.is_some()||a.generation.is_some()||a.manifest!=hex(requested.manifest)
        ||a.manifest!=p.manifest_sha256||p.source_read_identity.is_empty()||p.published_at.is_empty()
        || a.columns.is_empty()||a.columns.len()>256||a.columns.iter().any(|c|c.is_empty()||c.len()>256||c=="*")
        ||a.columns.iter().collect::<std::collections::BTreeSet<_>>().len()!=a.columns.len(){return None;}
    let is_derived=row.control.publication.as_ref().is_some_and(|r|!r.inputs.is_empty());
    let verify_inline_edges=match (a.derived,ledger.derived,is_derived){
        (None,None,false)=>false,
        (None,None,true) if inline_original(row)=>true,
        (Some(d),Some(cur),true) if d.revision>0 && d.generation>0 && d.subject_sha256.len()==64
            && d.subject_sha256.bytes().all(|v|v.is_ascii_digit()||(b'a'..=b'f').contains(&v))
            && d.subject_sha256==cur.subject_sha256 && d.revision==cur.revision && cur.revision==authorization_revision && d.generation==cur.generation
            && cur.input_checked==cur.input_pages && cur.predecessor_checked==cur.predecessor_pages && (cur.input_pages!=0 || cur.predecessor_pages!=0)
            && cur.managed_input_page>=-1 && (cur.managed_input_page<0 || (cur.managed_input_page as u64)<cur.input_checked) =>false,
        _=>return None,
    };
    Some(Projection{columns:a.columns,verify_inline_edges})
}

/// Verify both forms from the actual immutable published logical plan before accepting a new physical task.
pub fn original_plan(row:&Row, expected:Hash)->bool {
    use base64::Engine as _;
    if expected==[0;32] || row.document.is_empty(){return false}
    let Ok(doc)=serde_json::from_slice::<serde_json::Value>(&row.document) else{return false};
    let Some(logical)=doc.get("logical") else{return false};
    let expected_hex=expected.iter().map(|b|format!("{b:02x}")).collect::<String>();
    if logical.get("normalizedPlanSha256").and_then(|v|v.as_str())!=Some(expected_hex.as_str()){return false}
    let Some(raw)=logical.get("normalizedPlan").and_then(|v|v.as_str()) else{return false};
    let Ok(bytes)=base64::engine::general_purpose::STANDARD.decode(raw) else{return false};
    !bytes.is_empty() && meta_common::digest::sha256(&bytes)==expected
}

pub fn manifest_from_lease(row:&Row,lease:&Lease)->Option<Hash>{
    if row.principal!=lease.principal || lease.request.is_empty()||lease.request.len()>32768
        || meta_common::digest::sha256(&lease.request)!=lease.identity{return None}
    // Inspect only the common fields: another legitimate private-purpose admission has a different DSR1 fingerprint.
    let value=serde_json::from_slice::<serde_json::Value>(&lease.request).ok()?;
    if value.get("readId")?.as_str()?!=lease.id||value.get("principal")?.as_str()?!=lease.principal{return None}
    let manifest=value.get("manifest")?.as_str()?;
    if manifest.len()!=64||!manifest.bytes().all(|c|c.is_ascii_digit() || (b'a'..=b'f').contains(&c)){return None}
    let mut out=[0u8;32];for(i,b)in out.iter_mut().enumerate(){*b=u8::from_str_radix(&manifest[i*2..i*2+2],16).ok()?}Some(out)
}

pub fn ancestor_manifest(row:&Row,manifest:Hash)->bool {
    let Ok(x)=serde_json::from_slice::<Ledger>(&row.control.records) else{return false};
    x.snapshot.is_some_and(|p|!p.published_at.is_empty() && !p.source_read_identity.is_empty() &&
        p.manifest_sha256==manifest.iter().map(|b|format!("{b:02x}")).collect::<String>())
}

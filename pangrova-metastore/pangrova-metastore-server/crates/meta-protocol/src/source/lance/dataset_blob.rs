// SPDX-License-Identifier: Apache-2.0
//! Match the original persisted DatasetLedger.Admission record. Neither a SQL pin nor a hash alone grants a field.
use super::{AppendExact, Hash, InstantValue};
use crate::source::training::{Key, Lease, Row};
use serde::{Deserialize,Serialize};
use sha2::{Digest,Sha256};

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Read {
    pub lease: String,
    pub identity: Hash,
    pub preparing_plan: bool,
    pub field: Option<u32>,
    pub name: String,
    pub exact: Option<(u64,AppendExact)>,
}

#[derive(Serialize,Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct Id { tenant_id:String,catalog_name:String,schema_name:String,dataset_name:String }
#[derive(Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct DatasetKey { id:Id, version:u64 }
#[derive(Serialize,Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct Original {
    key:DatasetKey,manifest:String,principal:String,read_id:String,start:Option<u64>,stop:Option<u64>,
    columns:Vec<String>,worker_id:Option<String>,worker_incarnation:Option<String>,
    owner_id:String,owner_incarnation:String,fence:u64,expires:String,strategy:String,derived:Option<serde_json::Value>,
    generation:Option<String>,state:String,
}
#[derive(Deserialize)]
struct Ledger { snapshot: Option<Snapshot> }
#[derive(Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct Snapshot { manifest_sha256:String, source_read_identity:String, published_at:String }

/// A real managed declaration can publish exactly one official Blob column. No column ordinal implies a physical ID.
pub fn blob_name(document:&[u8])->Option<String> {
    #[derive(Deserialize)] struct Physical{columns:Vec<Column>,properties:std::collections::BTreeMap<String,String>}
    #[derive(Deserialize)] struct Column{name:String}
    let doc=serde_json::from_slice::<Physical>(document).ok()?;
    let prefix="lance.blob.column.";
    let mut physical=doc.properties.iter().filter(|(k,_)|k.starts_with(prefix));
    let(k,v)=physical.next()?;let field=k.strip_prefix(prefix)?;
    (doc.properties.get("lance.blob.managed").is_some_and(|x|x=="true") && !field.is_empty() && v=="true" && physical.next().is_none()
        && doc.columns.iter().filter(|c|c.name==field).count()==1).then(||field.to_owned())
}
pub fn unique_blob(document:&[u8],field:&str)->bool {blob_name(document).as_deref()==Some(field)}

pub fn original_manifest(row:&Row,lease:&Lease,request:&Read)->Option<Hash>{
    if !original(row,lease,request){return None;}
    let admission:Original=serde_json::from_slice(&lease.request).ok()?;
    let mut digest=[0u8;32];let bytes=admission.manifest.as_bytes();
    if bytes.len()!=64{return None;}
    fn digit(n:u8)->Option<u8>{match n{b'0'..=b'9'=>Some(n-b'0'),b'a'..=b'f'=>Some(n-b'a'+10),_=>None}}
    for (i,h) in digest.iter_mut().enumerate(){*h=digit(bytes[2*i])?*16+digit(bytes[2*i+1])?;}
    Some(digest)
}
fn key(a:&DatasetKey,b:&Key)->bool {
    a.id.tenant_id==b.tenant && a.id.catalog_name==b.catalog && a.id.schema_name==b.schema
        && a.id.dataset_name==b.dataset && a.version==b.version
}

// Dataset reads currently issue millisecond UTC Java Instant strings; reject any other representation.
pub(in crate::source) fn utc_millis(v:&str)->Option<InstantValue>{
    let s=v.as_bytes();
    if !matches!(s.len(),20|24) || s[4]!=b'-' || s[7]!=b'-' || s[10]!=b'T' || s[13]!=b':' ||
        s[16]!=b':' || s.last()!=Some(&b'Z') {return None;}
    let n=|p:usize,l:usize|->Option<i64>{
        let b=s.get(p..p+l)?; if !b.iter().all(u8::is_ascii_digit){return None;}
        Some(b.iter().fold(0,|x,&c| x*10+i64::from(c-b'0')))
    };
    let(mut y,m,d,h,min,sec)=(n(0,4)?,n(5,2)?,n(8,2)?,n(11,2)?,n(14,2)?,n(17,2)?);
    if !(1970..=9999).contains(&y) || !(1..=12).contains(&m) || h>23 || min>59 || sec>59 {return None;}
    let leap=y%4==0 && (y%100!=0 || y%400==0);
    if !(1..=match m{2=>28+i64::from(leap),4|6|9|11=>30,_=>31}).contains(&d){return None;}
    let ms=if s.len()==24{if s[19]!=b'.'{return None;}let ms=n(20,3)?;if ms==0{return None;}ms}else{0};
    if m<=2{y-=1;}
    let era=y/400;let yoe=y%400;let mp=if m>2{m-3}else{m+9};
    let days=era*146097+365*yoe+yoe/4-yoe/100+(153*mp+2)/5+d-1-719468;
    Some(InstantValue{epoch_second:days*86400+h*3600+min*60+sec,nano:(ms*1_000_000) as u32})
}

pub fn original(row:&Row, lease:&Lease, request:&Read)->bool {
    if lease.request.len()>32*1024 || lease.request.is_empty() || row.control.records.len()>256*1024
        || lease.identity!=request.identity || lease.id!=request.lease || Sha256::digest(&lease.request)[..]!=lease.identity
        || request.name.is_empty() || request.name.len()>256{return false;}
    let Ok(a)=serde_json::from_slice::<Original>(&lease.request) else{return false};
    // Preserve Jackson record ordering and reject duplicate, extra, absent, reordered, or trailing fields.
    if serde_json::to_vec(&a).ok().as_deref()!=Some(&lease.request) {return false;}
    let Ok(ledger)=serde_json::from_slice::<Ledger>(&row.control.records) else{return false};
    let Some(publication)=ledger.snapshot else{return false};
    key(&a.key,&row.id) && !publication.source_read_identity.is_empty() && !publication.published_at.is_empty()
        && a.manifest.len()==64 && a.manifest.bytes().all(|c|c.is_ascii_digit()||(b'a'..=b'f').contains(&c))
        && a.manifest==publication.manifest_sha256 && a.principal==lease.principal && a.read_id==lease.id
        && a.owner_id==lease.owner && a.owner_incarnation==lease.incarnation && a.fence==lease.fence
        && utc_millis(&a.expires)==Some(lease.expires) && a.strategy=="SNAPSHOT" && a.state=="PREPARING"
        && a.start.is_none() && a.stop.is_none() && a.derived.is_none() && a.generation.is_none()
        && a.worker_id.is_none() && a.worker_incarnation.is_none() && lease.worker.is_empty() && lease.worker_incarnation.is_empty()
        && a.columns.len()==1 && a.columns[0]==request.name
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]fn native_field_name_requires_one_original_managed_column(){
        let d=br#"{"columns":[{"name":"id"},{"name":"frame"}],"properties":{"lance.blob.managed":"true","lance.blob.column.frame":"true"}}"#;
        assert!(unique_blob(d,"frame"));assert!(!unique_blob(d,"id"));
        let other=br#"{"columns":[{"name":"frame"},{"name":"scene"}],"properties":{"lance.blob.managed":"true","lance.blob.column.frame":"true","lance.blob.column.scene":"true"}}"#;
        assert!(!unique_blob(other,"frame"));
    }
    #[test]fn utc_receipt_does_not_normalize_a_different_lease(){
        assert_eq!(utc_millis("1970-01-01T00:00:00Z").unwrap().epoch_second,0);
        assert_eq!(utc_millis("2000-02-29T12:34:56.123Z").unwrap(),InstantValue{epoch_second:951827696,nano:123000000});
        assert!(utc_millis("2100-02-29T00:00:00Z").is_none());
        assert!(utc_millis("2026-12-30T12:00:00.000Z").is_none());
    }
}

use prost::Message;
use std::{fs,env,collections::HashSet};
include!("rust-generated/pangrova.protocol.meta.v1.rs");
use worker_contract_fixture::Value;
use fixture_observation::Outcome;
type V<T> = Result<T,&'static str>;
const GENERATION:u64=(1<<63)+3;
const REVISION:u64=(1<<63)+10;
const TOKEN:i64=i64::MAX;
const DOMAIN:&str="00000000-0000-0000-0000-000000000001";
const INC:&str="00000000-0000-0000-0000-000000000002";
fn req(ok:bool)->V<()> {if ok {Ok(())}else{Err("contract")}}
fn time(sec:i64,nano:u32)->AnchorInstant {AnchorInstant{epoch_second:Some(sec),nano:Some(nano)}}
fn instant(v:&AnchorInstant)->V<(i64,u32)> {let s=v.epoch_second.ok_or("seconds")?;let n=v.nano.ok_or("nanos")?;req((-31557014167219200..=31556889864403199).contains(&s)&&n<1_000_000_000)?;Ok((s,n))}
fn java_ws(c:char)->bool{matches!(c,'\u{0009}'..='\u{000d}'|'\u{001c}'..='\u{001f}'|'\u{0020}'|'\u{1680}'|'\u{2000}'..='\u{2006}'|'\u{2008}'..='\u{200a}'|'\u{2028}'..='\u{2029}'|'\u{205f}'|'\u{3000}')}
fn text(v:&str,cap:usize)->V<()> {req(v.len()<=cap&&!v.chars().all(java_ws))}
fn uuid(v:&str)->V<()> {req(v.len()==36&&v.bytes().enumerate().all(|(i,c)|if [8,13,18,23].contains(&i){c==b'-'}else{c.is_ascii_digit()||(b'a'..=b'f').contains(&c)}))}
fn identity(v:&FixtureWorkerIdentity)->V<()> {text(&v.worker_id,4096)?;uuid(&v.admission_domain_id)?;uuid(&v.incarnation_id)}
fn route()->ReadRoute {ReadRoute{cluster_incarnation:b"cluster\0A".to_vec(),group_id:b"group-A".to_vec(),scope_id:"scope-β".as_bytes().to_vec(),owner_epoch:Some(GENERATION),directory_revision:Some(u64::MAX-1),authority_epoch:Some(9)}}
fn id()->FixtureWorkerIdentity{FixtureWorkerIdentity{worker_id:"worker-test".into(),admission_domain_id:DOMAIN.into(),incarnation_id:INC.into()}}
fn registration(inventory:&str)->FixtureRegistration{FixtureRegistration{identity:Some(id()),host:"worker-test.example".into(),http_port:Some(8210),transport_port:Some(8211),result_port:Some(0),copy_tls_port:Some(0),protocol_version:Some(2),rack_id:None,data_locality:vec![],capability_inventory_base64:inventory.into(),shuffle:None,cdc_ingest_supported:Some(false),stage:None}}
fn member(inventory:&str)->FixtureMembership{FixtureMembership{registration:Some(registration(inventory)),generation:Some(GENERATION),fencing_token:Some(TOKEN),revision:Some(REVISION),registered_at:Some(time(1000,10)),committed_expires_at:Some(time(1060,10)),lifecycle:2}}
fn soft()->FixtureTelemetry{FixtureTelemetry{expected_identity:Some(id()),expected_generation:Some(GENERATION),expected_token:Some(TOKEN),memory_pressure:"NONE".into(),cpu_utilization:Some(0.0),in_flight_count:Some(0),available_memory_bytes:Some(4096),cache_summary:None,observed_at:Some(time(1001,0))}}
fn renew()->FixtureRenew{FixtureRenew{expected_identity:Some(id()),expected_generation:Some(GENERATION),expected_token:Some(TOKEN),operation_id:b"op-1".to_vec(),request_digest:vec![0;32]}}
fn list()->FixtureDiscovery{FixtureDiscovery{route:Some(route()),revision:Some(REVISION),watch:Some(false),continuation:vec![],max_members:Some(2)}}
fn page(inventory:&str)->FixtureObservation{FixtureObservation{outcome:Some(Outcome::Page(FixtureDiscoveryPage{route:Some(route()),applied_revision:Some(REVISION),members:vec![member(inventory)],next_continuation:vec![]}))}}
fn register(r:&FixtureRegistration,inventory:&str)->V<()>{
    identity(r.identity.as_ref().ok_or("identity")?)?;text(&r.host,253)?;
    req(r.host.as_bytes()[0].is_ascii_alphanumeric()&&r.host.bytes().all(|v|v.is_ascii_alphanumeric()||v==b'.'||v==b'-'))?;
    for port in [r.http_port,r.transport_port,r.result_port,r.copy_tls_port]{req(port.is_some_and(|x|x<=65535))?;}
    req(r.protocol_version==Some(2)&&r.cdc_ingest_supported.is_some())?;
    // Exact actual Java-generated capability fixture. This is NOT a general Rust inventory validator.
    req(r.capability_inventory_base64==inventory&&inventory.len()<=4194304)?;
    let mut metadata=r.clone();metadata.capability_inventory_base64.clear();req(metadata.encoded_len()<=1048576)?;
    if let Some(s)=&r.shuffle{match s.mode.as_str(){
        "NATIVE"|"LOCAL"=>req(s.provider.is_none())?,
        "REMOTE"=>{let p=s.provider.as_ref().ok_or("provider")?;req(!p.is_empty()&&p.as_bytes()[0].is_ascii_lowercase()&&p.bytes().all(|c|c.is_ascii_lowercase()||c.is_ascii_digit()||c==b'-'))?;},
        _=>return Err("shuffle")
    }}
    if let Some(s)=&r.stage{
        req(r.copy_tls_port.is_some_and(|p|p!=0)&&matches!(s.mode.as_str(),"EXACT_VERSIONED"|"GOVERNED_CONTENT")&&s.backend_sha256.len()==64&&s.backend_sha256.bytes().all(|c|c.is_ascii_digit()|| (b'a'..=b'f').contains(&c))&&s.max_source_bytes.is_some_and(|n|n>0))?;
        req(!s.allowed_mime_types.is_empty()&&s.allowed_mime_types.len()<=128&&s.allowed_mime_types.windows(2).all(|p|p[0]<p[1])&&s.allowed_mime_types.iter().all(|x|!x.is_empty()&&x.len()<=128&&x.bytes().all(|b|(33..=126).contains(&b))))?;
    }
    Ok(())
}
fn membership(v:&FixtureMembership,inventory:&str)->V<()>{
    register(v.registration.as_ref().ok_or("registration")?,inventory)?;
    req(v.generation.is_some_and(|g|g>0)&&v.fencing_token.is_some_and(|t|t>0)&&v.revision.is_some_and(|r|r>0)&&(1..=4).contains(&v.lifecycle))?;
    req(instant(v.committed_expires_at.as_ref().ok_or("expiry")?)?>instant(v.registered_at.as_ref().ok_or("registered")?)?)
}
fn expected(i:Option<&FixtureWorkerIdentity>,g:Option<u64>,t:Option<i64>)->V<bool>{let i=i.ok_or("identity")?;identity(i)?;req(g.is_some_and(|v|v>0)&&t.is_some_and(|v|v>0))?;Ok(*i==id()&&g==Some(GENERATION)&&t==Some(TOKEN))}
fn telemetry(v:&FixtureTelemetry)->V<&'static str>{
    let matched=expected(v.expected_identity.as_ref(),v.expected_generation,v.expected_token)?;
    text(&v.memory_pressure,128)?;
    req(v.cpu_utilization.is_some_and(|x|x.is_finite()&&(0.0..=1.0).contains(&x))&&v.in_flight_count.is_some_and(|n|n>=0)&&v.available_memory_bytes.is_some_and(|n|n>=0))?;
    instant(v.observed_at.as_ref().ok_or("observed")?)?;
    if let Some(c)=&v.cache_summary{req(c.paths.len()<=100)?;for p in &c.paths{text(p,4096)?;}}
    Ok(if matched{"soft"}else{"fenced"})
}
fn renewal(v:&FixtureRenew)->V<&'static str>{let matched=expected(v.expected_identity.as_ref(),v.expected_generation,v.expected_token)?;req(!v.operation_id.is_empty()&&v.operation_id.len()<=128&&v.request_digest.len()==32)?;Ok(if matched{"eligible"}else{"fenced"})}
fn discovery(v:&FixtureDiscovery)->V<()> {req(v.route.as_ref()==Some(&route())&&v.revision.is_some_and(|r|r>0)&&v.watch.is_some()&&v.max_members.is_some_and(|x|x>0&&x<=128)&&v.continuation.len()<=128&&(!v.watch.unwrap_or(false)||v.continuation.is_empty()))}
fn observation(v:&FixtureObservation,inventory:&str)->V<&'static str>{match v.outcome.as_ref().ok_or("outcome")?{
    Outcome::Absent(a)=>{req(a.route.as_ref()==Some(&route())&&a.applied_revision==Some(REVISION)&&a.worker_id==id().worker_id)?;Ok("absent")},
    Outcome::Fenced(a)=>{req(a.route.as_ref()==Some(&route())&&a.applied_revision==Some(REVISION))?;let i=a.expected_identity.as_ref().ok_or("identity")?;identity(i)?;req(*i==id()&&a.expected_generation==Some(GENERATION)&&a.expected_token==Some(TOKEN))?;Ok("fenced")},
    Outcome::Unknown(_)=>Ok("unknown"),Outcome::Resync(_)=>Ok("resync"),
    Outcome::Page(p)=>{
       req(p.route.as_ref()==Some(&route())&&p.applied_revision==Some(REVISION)&&p.members.len()<=128&&p.next_continuation.len()<=128)?;
       let mut seen=HashSet::new();
       for m in &p.members{membership(m,inventory)?;req(m.revision.unwrap_or(0)<=REVISION&&seen.insert(&m.registration.as_ref().unwrap().identity.as_ref().unwrap().worker_id))?;}
       Ok("page")
    }
}}
fn validate(raw:&[u8],inventory:&str)->V<&'static str>{
    req(raw.len()<=5242906)?;
    let f=WorkerContractFixture::decode(raw).map_err(|_|"decode")?;
    req(f.encode_to_vec()==raw)?;
    match f.value.as_ref().ok_or("value")?{
        Value::Membership(m)=>{membership(m,inventory)?;Ok("member")},
        Value::Telemetry(v)=>telemetry(v),Value::Renew(v)=>renewal(v),
        Value::Discovery(v)=>{discovery(v)?;Ok("discovery")},
        Value::Observation(v)=>observation(v,inventory)
    }
}
fn hex(raw:&[u8])->String{raw.iter().map(|b|format!("{b:02x}")).collect()}
fn unhex(s:&str)->Vec<u8>{(0..s.len()).step_by(2).map(|i|u8::from_str_radix(&s[i..i+2],16).unwrap()).collect()}
fn wrap(v:Value)->Vec<u8>{WorkerContractFixture{value:Some(v)}.encode_to_vec()}
fn main(){
    let args:Vec<_>=env::args().collect();let base=&args[1];let inv=fs::read_to_string(format!("{base}/inventory.txt")).unwrap();
    let java=fs::read_to_string(format!("{base}/java-vectors.tsv")).unwrap();
    let mut independently_generated=vec![
       ("member","member",wrap(Value::Membership(member(&inv)))),
       ("soft-zero","soft",wrap(Value::Telemetry(soft()))),
       ("renew","eligible",wrap(Value::Renew(renew()))),
       ("list","discovery",wrap(Value::Discovery(list()))),
       ("page","page",wrap(Value::Observation(page(&inv)))),
       ("unknown","unknown",wrap(Value::Observation(FixtureObservation{outcome:Some(Outcome::Unknown(FixtureUnknown{}))}))),
       ("absent","absent",wrap(Value::Observation(FixtureObservation{outcome:Some(Outcome::Absent(FixtureKnownAbsent{route:Some(route()),applied_revision:Some(REVISION),worker_id:id().worker_id}))}))),
    ];
    let mut passed=0;
    for l in java.lines(){let mut f=l.split('\t');let name=f.next().unwrap();let expected=f.next().unwrap();let raw=unhex(f.next().unwrap());
        let observed=validate(&raw,&inv).unwrap_or("reject");assert_eq!(observed,expected,"{name}");
        if let Some((_,_,independent))=independently_generated.iter().find(|(n,_,_)|*n==name){assert_eq!(independent,&raw,"independent bytes {name}");}
        passed+=1;
    }
    // Rust independently constructs stale and malformed requests for reciprocal Java validation.
    let mut old=renew();old.expected_token=Some(TOKEN-1);independently_generated.push(("rust-stale-token","fenced",wrap(Value::Renew(old))));
    let mut invalid=soft();invalid.expected_identity.as_mut().unwrap().incarnation_id="wrong".into();
    independently_generated.push(("rust-invalid-incarnation","reject",wrap(Value::Telemetry(invalid))));
    let mut bad=member(&inv);bad.registration.as_mut().unwrap().copy_tls_port=None;
    independently_generated.push(("rust-missing-port","reject",wrap(Value::Membership(bad))));
    let mut invalid=list();invalid.max_members=Some(129);independently_generated.push(("rust-list-limit","reject",wrap(Value::Discovery(invalid))));
    let vectors=independently_generated.iter().map(|(n,e,b)|{assert_eq!(validate(b,&inv).unwrap_or("reject"),*e);format!("{n}\t{e}\t{}\n",hex(b))}).collect::<String>();
    fs::write(format!("{base}/rust-vectors.tsv"),vectors).unwrap();println!("Java vectors {passed}; independent Rust vectors {}",independently_generated.len());
}

use prost::Message;
use std::{fs,env};
include!("rust-generated/pangrova.protocol.meta.v1.rs");
use current_anchor_observation::Value;
use read_current_execution_anchor_response::Result as Outcome;
const MAX_WIRE_BYTES:usize=16_384;
const ID:&str="exec-执行-𝄞";
const OWNER:&str=" coordinator 1 ";
const INC:&str="old-ß";
const OWNER_EPOCH:u64=(1u64<<63)+3;
const APPLIED:u64=(1u64<<63)+10;
type Validation<T> = std::result::Result<T, &'static str>;
fn require(b:bool)->Validation<()> { if b {Ok(())} else {Err("invalid candidate contract")} }
fn time(sec:i64,nano:u32)->AnchorInstant {AnchorInstant{epoch_second:Some(sec),nano:Some(nano)}}
fn instant(v:&AnchorInstant)->Validation<(i64,u32)> {
    let sec=v.epoch_second.ok_or("missing seconds")?; let nano=v.nano.ok_or("missing nanos")?;
    require((-31557014167219200..=31556889864403199).contains(&sec) && nano<1_000_000_000)?; Ok((sec,nano))
}
// Mirrors actual Java 17 String.isBlank (Character.isWhitespace), preserving NBSP and original bytes.
fn java_ws(c:char)->bool { matches!(c,'\u{0009}'..='\u{000d}'|'\u{001c}'..='\u{001f}'|'\u{0020}'|'\u{1680}'|'\u{2000}'..='\u{2006}'|'\u{2008}'..='\u{200a}'|'\u{2028}'..='\u{2029}'|'\u{205f}'|'\u{3000}') }
fn id(s:&str)->Validation<()> {require(s.len()<=4096 && !s.chars().all(java_ws))}
fn opaque(b:&[u8])->Validation<()> {require(!b.is_empty() && b.len()<=128)}
fn route(r:&ReadRoute)->Validation<()> { opaque(&r.cluster_incarnation)?;opaque(&r.group_id)?;opaque(&r.scope_id)?; require(r.owner_epoch.is_some_and(|x|x!=0)&&r.directory_revision.is_some_and(|x|x!=0)&&r.authority_epoch.is_some_and(|x|x!=0)) }
fn request(q:&ReadCurrentExecutionAnchorRequest)->Validation<()> {route(q.route.as_ref().ok_or("route")?)?;id(&q.execution_id)?;instant(q.absolute_deadline.as_ref().ok_or("deadline")?)?;require(q.minimum_applied_revision!=Some(0))}
fn anchor_valid(a:&CurrentExecutionAnchor)->Validation<((i64,u32),(i64,u32))>{id(&a.execution_id)?;id(&a.owner_id)?;id(&a.owner_incarnation)?;require(a.fencing_token.is_some_and(|x|x>0))?;let start=instant(a.acquired_at.as_ref().ok_or("acquired")?)?;let end=instant(a.expires_at.as_ref().ok_or("expires")?)?;require(end>start)?;Ok((start,end))}
fn validate(q:&ReadCurrentExecutionAnchorRequest,r:&ReadCurrentExecutionAnchorResponse)->Validation<&'static str> {
    request(q)?;
    match r.result.as_ref().ok_or("result")? {
        Outcome::Unavailable(u)=>{require((1..=5).contains(&u.reason))?;Ok("unavailable")},
        Outcome::Observation(o)=>{
            require(o.execution_id==q.execution_id&&o.route.is_some()&&o.route==q.route)?;
            let rev=o.applied_revision.ok_or("revision")?;require(rev>0&&q.minimum_applied_revision.is_none_or(|x|rev>=x))?;
            let observed=instant(o.observed_at.as_ref().ok_or("observed")?)?;require(observed<instant(q.absolute_deadline.as_ref().ok_or("deadline")?)?)?;
            match o.value.as_ref().ok_or("value")? {
                Value::Absent(_)=>Ok("absent"),
                Value::Live(a)=>{let (start,end)=anchor_valid(a)?;require(a.execution_id==q.execution_id&&start<=observed&&end>observed)?;Ok("live")}
            }
        }
    }
}
fn base_route()->ReadRoute {ReadRoute{cluster_incarnation:b"cluster\0A".to_vec(),group_id:b"group-A".to_vec(),scope_id:"scope-β".as_bytes().to_vec(),owner_epoch:Some(OWNER_EPOCH),directory_revision:Some(u64::MAX-1),authority_epoch:Some(9)}}
fn base_request()->ReadCurrentExecutionAnchorRequest{ReadCurrentExecutionAnchorRequest{route:Some(base_route()),execution_id:ID.into(),absolute_deadline:Some(time(1798110000,123456790)),minimum_applied_revision:Some(APPLIED)}}
fn anchor()->CurrentExecutionAnchor{CurrentExecutionAnchor{execution_id:ID.into(),owner_id:OWNER.into(),owner_incarnation:INC.into(),fencing_token:Some(i64::MAX),acquired_at:Some(time(1798100000,123456788)),expires_at:Some(time(1798100000,123456790))}}
fn observation()->CurrentAnchorObservation{CurrentAnchorObservation{route:Some(base_route()),applied_revision:Some(APPLIED),observed_at:Some(time(1798100000,123456789)),value:Some(Value::Live(anchor())),execution_id:ID.into()}}
fn response(o:CurrentAnchorObservation)->ReadCurrentExecutionAnchorResponse {ReadCurrentExecutionAnchorResponse{result:Some(Outcome::Observation(o))}}
fn unavailable(reason:i32)->ReadCurrentExecutionAnchorResponse {ReadCurrentExecutionAnchorResponse{result:Some(Outcome::Unavailable(CurrentAnchorUnavailable{reason}))}}
struct Vector {name:&'static str,kind:&'static str,expected:&'static str,wire:Vec<u8>}
fn q(n:&'static str,e:&'static str,x:ReadCurrentExecutionAnchorRequest)->Vector{Vector{name:n,kind:"q",expected:e,wire:x.encode_to_vec()}}
fn r(n:&'static str,e:&'static str,x:ReadCurrentExecutionAnchorResponse)->Vector{Vector{name:n,kind:"r",expected:e,wire:x.encode_to_vec()}}
fn req(n:&'static str,e:&'static str,f:impl FnOnce(&mut ReadCurrentExecutionAnchorRequest))->Vector{let mut x=base_request();f(&mut x);q(n,e,x)}
fn obs(n:&'static str,e:&'static str,f:impl FnOnce(&mut CurrentAnchorObservation))->Vector{let mut x=observation();f(&mut x);r(n,e,response(x))}
fn live(o:&mut CurrentAnchorObservation)->&mut CurrentExecutionAnchor{match o.value.as_mut().unwrap(){Value::Live(a)=>a,_=>panic!()}}
fn append(mut a:Vec<u8>,b:&[u8])->Vec<u8>{a.extend(b);a}
fn unknown(b:Vec<u8>)->Vec<u8>{append(b,&[0xa0,0x06,0x01])}
fn first_len(b:&[u8])->(usize,usize){assert!(b.len()>1&&b[0]==0x0a);let(mut end,mut len,mut shift)=(1,0,0);loop{assert!(end<b.len()&&shift<28);let x=b[end];end+=1;len|=((x&127)as usize)<<shift;if x&128==0{break}shift+=7;}assert!(len<=b.len()-end);(end,len)}
fn varint(mut x:usize)->Vec<u8>{let mut v=Vec::new();loop{let b=(x&127)as u8;x>>=7;v.push(if x==0{b}else{b|128});if x==0{return v}}}
fn mutate_first(b:Vec<u8>,f:impl FnOnce(Vec<u8>)->Vec<u8>)->Vec<u8>{let(e,l)=first_len(&b);let inner=f(b[e..e+l].to_vec());let mut out=vec![0x0a];out.extend(varint(inner.len()));out.extend(inner);out.extend(&b[e+l..]);out}
fn nonminimal_authority_epoch(mut b:Vec<u8>)->Vec<u8>{assert!(b.len()>=2&&b[b.len()-2]==0x30&&b[b.len()-1]==0x09);b.pop();b.extend([0x89,0x00]);b}
fn reorder_first(b:Vec<u8>)->Vec<u8>{let(e,l)=first_len(&b);append(b[e+l..].to_vec(),&b[..e+l])}
fn duplicate_first(b:Vec<u8>)->Vec<u8>{let(e,l)=first_len(&b);let first=b[..e+l].to_vec();append(b,&first)}
fn raw(n:&'static str,k:&'static str,wire:Vec<u8>)->Vector{Vector{name:n,kind:k,expected:"reject",wire}}
fn vectors()->Vec<Vector>{vec![
    q("request-high-uint64","request",base_request()),
    req("request-no-minimum","request",|x|x.minimum_applied_revision=None),
    req("request-epoch-zero-with-nano-zero","request",|x|x.absolute_deadline=Some(time(0,0))),
    req("request-negative-seconds","request",|x|x.absolute_deadline=Some(time(-1,999999999))),
    req("request-no-route","reject",|x|x.route=None),
    req("request-empty-scope","reject",|x|x.route.as_mut().unwrap().scope_id.clear()),
    req("request-oversize-scope","reject",|x|x.route.as_mut().unwrap().scope_id=vec![0;129]),
    req("request-oversize-execution-id","reject",|x|x.execution_id="x".repeat(4097)),
    req("request-oversize-raw-frame","reject",|x|x.execution_id="x".repeat(MAX_WIRE_BYTES)),
    req("request-zero-owner-epoch","reject",|x|x.route.as_mut().unwrap().owner_epoch=Some(0)),
    req("request-no-authority-epoch","reject",|x|x.route.as_mut().unwrap().authority_epoch=None),
    req("request-zero-minimum","reject",|x|x.minimum_applied_revision=Some(0)),
    req("request-missing-nano","reject",|x|x.absolute_deadline=Some(AnchorInstant{epoch_second:Some(1),nano:None})),
    req("request-invalid-nano","reject",|x|x.absolute_deadline=Some(time(1,1000000000))),
    req("request-blank-execution","reject",|x|x.execution_id="\u{2003}\u{001c}".into()),
    req("request-nbsp-kept","request",|x|x.execution_id="\u{00a0}".into()),
    Vector{name:"request-invalid-utf8",kind:"q",expected:"reject",wire:vec![0x12,0x01,0xff]},
    raw("request-unknown-outer","q",unknown(base_request().encode_to_vec())),
    raw("request-unknown-nested-route","q",mutate_first(base_request().encode_to_vec(),unknown)),
    raw("request-duplicate-route","q",duplicate_first(base_request().encode_to_vec())),
    raw("request-reordered-fields","q",reorder_first(base_request().encode_to_vec())),
    raw("request-nonminimal-varint","q",mutate_first(base_request().encode_to_vec(),nonminimal_authority_epoch)),
    r("live-exact-nanos-signed-max","live",response(observation())),
    obs("authoritative-absent","absent",|x|x.value=Some(Value::Absent(CurrentAnchorAbsent{}))),
    obs("absent-missing-request-identity","reject",|x|{x.value=Some(Value::Absent(CurrentAnchorAbsent{}));x.execution_id.clear()}),
    obs("absent-wrong-request-identity","reject",|x|{x.value=Some(Value::Absent(CurrentAnchorAbsent{}));x.execution_id="other".into()}),
    raw("response-unknown-outer","r",unknown(response(observation()).encode_to_vec())),
    raw("response-unknown-observation","r",mutate_first(response(observation()).encode_to_vec(),unknown)),
    raw("response-unknown-nested-route","r",mutate_first(response(observation()).encode_to_vec(),|b|mutate_first(b,unknown))),
    raw("response-duplicate-oneof","r",append(response(observation()).encode_to_vec(),&unavailable(1).encode_to_vec())),
    r("no-quorum-not-absence","unavailable",unavailable(1)),
    r("stale-route-not-absence","unavailable",unavailable(3)),
    r("unknown-failure-enum","reject",unavailable(99)),
    r("missing-result","reject",ReadCurrentExecutionAnchorResponse{result:None}),
    obs("missing-value","reject",|x|x.value=None),
    obs("wrong-group","reject",|x|x.route.as_mut().unwrap().group_id=b"group-B".to_vec()),
    obs("wrong-cluster-incarnation","reject",|x|x.route.as_mut().unwrap().cluster_incarnation=b"other-cluster".to_vec()),
    obs("wrong-scope-id","reject",|x|x.route.as_mut().unwrap().scope_id=b"other-scope".to_vec()),
    obs("wrong-owner-epoch","reject",|x|x.route.as_mut().unwrap().owner_epoch=Some(OWNER_EPOCH+1)),
    obs("wrong-authority-epoch","reject",|x|x.route.as_mut().unwrap().authority_epoch=Some(10)),
    obs("wrong-directory-revision","reject",|x|x.route.as_mut().unwrap().directory_revision=Some(u64::MAX)),
    obs("missing-revision","reject",|x|x.applied_revision=None),
    obs("zero-revision","reject",|x|x.applied_revision=Some(0)),
    obs("revision-unsigned-regression","reject",|x|x.applied_revision=Some(i64::MAX as u64)),
    obs("live-wrong-execution","reject",|x|live(x).execution_id="other".into()),
    obs("token-missing","reject",|x|live(x).fencing_token=None),
    obs("response-oversize-raw-frame","reject",|x|live(x).owner_id="x".repeat(MAX_WIRE_BYTES)),
    obs("token-zero","reject",|x|live(x).fencing_token=Some(0)),
    obs("token-negative-not-unsigned","reject",|x|live(x).fencing_token=Some(-1)),
    obs("expires-at-observation","reject",|x|{let t=x.observed_at;live(x).expires_at=t}),
    obs("acquired-after-observation","reject",|x|{let a=live(x);a.acquired_at=Some(time(1798100000,123456790));a.expires_at=Some(time(1798100000,123456791));}),
    obs("observation-at-deadline","reject",|x|{x.observed_at=base_request().absolute_deadline;x.value=Some(Value::Absent(CurrentAnchorAbsent{}))}),
    obs("missing-observed-at","reject",|x|x.observed_at=None),
    obs("nanos-overflow","reject",|x|live(x).expires_at=Some(time(1798100000,1000000000))),
]}
fn classify(kind:&str,wire:&[u8])->&'static str{
    if wire.len()>MAX_WIRE_BYTES{return "reject"}
    if kind=="q"{return ReadCurrentExecutionAnchorRequest::decode(wire).map_err(|_|"parse").and_then(|q|{require(q.encode_to_vec()==wire)?;request(&q).map(|_|"request")}).unwrap_or("reject")}
    ReadCurrentExecutionAnchorResponse::decode(wire).map_err(|_|"parse").and_then(|r|{require(r.encode_to_vec()==wire)?;validate(&base_request(),&r)}).unwrap_or("reject")
}
fn hex(b:&[u8])->String{if b.is_empty(){return "-".into()}b.iter().map(|x|format!("{x:02x}")).collect()}
fn unhex(s:&str)->Vec<u8>{if s=="-"{return Vec::new()}assert!(s.len()%2==0);(0..s.len()).step_by(2).map(|i|u8::from_str_radix(&s[i..i+2],16).unwrap()).collect()}
fn main(){let args:Vec<String>=env::args().collect();let expected=vectors();let mut out=String::new();for v in &expected{assert_eq!(classify(v.kind,&v.wire),v.expected,"{}",v.name);out.push_str(&format!("{}\t{}\t{}\t{}\n",v.name,v.kind,v.expected,hex(&v.wire)));}if args[1]=="write" {fs::write(&args[2],out).unwrap()}else{let text=fs::read_to_string(&args[2]).unwrap();let rows:Vec<_>=text.lines().collect();assert_eq!(rows.len(),expected.len());for (line,v) in rows.iter().zip(&expected){let f:Vec<_>=line.split('\t').collect();assert_eq!(&f[..3],&[v.name,v.kind,v.expected]);let wire=unhex(f[3]);assert_eq!(classify(v.kind,&wire),v.expected,"{}",v.name);if v.expected!="reject"{assert_eq!(wire,v.wire,"{}",v.name);}}}println!("Rust generated anchor candidate vectors PASS {}/{}",expected.len(),expected.len());}

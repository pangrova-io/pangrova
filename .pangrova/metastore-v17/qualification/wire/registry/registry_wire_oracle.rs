//! Qualification of generated product Registry root. Uses actual canonical
//! original WorkerIntent/model conversion, but no authenticated actor or RPC.
use meta_protocol::rpc as p;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    storage::PersistedLogId,
    worker as m,
};
use prost::Message;
use sha2::{Digest, Sha256};
type R<T> = Result<T, &'static str>;
fn need<T>(v: Option<T>) -> R<T> {
    v.ok_or("missing exact presence")
}
fn check(v: bool) -> R<()> {
    if v {
        Ok(())
    } else {
        Err("invalid exact contract")
    }
}
fn sha(v: &[u8]) -> R<[u8; 32]> {
    v.try_into().map_err(|_| "wrong SHA length")
}
fn time(v: &Option<p::AnchorInstant>) -> R<InstantValue> {
    let x = need(v.as_ref())?;
    let t = InstantValue {
        epoch_second: need(x.epoch_second)?,
        nano: need(x.nano)?,
    };
    t.validate().map_err(|_| "invalid time")?;
    Ok(t)
}
fn route(v: &Option<p::ReadRoute>) -> R<MetaScopeRoute> {
    let x = need(v.as_ref())?;
    let r = MetaScopeRoute {
        cluster_incarnation: x.cluster_incarnation.clone(),
        group_id: x.group_id.clone(),
        scope_id: x.scope_id.clone(),
        owner_epoch: need(x.owner_epoch)?,
        directory_revision: need(x.directory_revision)?,
        authority_epoch: need(x.authority_epoch)?,
    };
    r.validate().map_err(|_| "invalid route")?;
    m::require_worker_registry_scope(&r.scope_id).map_err(|_| "foreign scope")?;
    Ok(r)
}
fn id(v: &Option<p::WorkerProcessIdentity>) -> R<m::WorkerIdentity> {
    let x = need(v.as_ref())?;
    Ok(m::WorkerIdentity {
        worker_id: x.worker_id.clone(),
        admission_domain_id: x.admission_domain_id.clone(),
        incarnation_id: x.incarnation_id.clone(),
    })
}
fn fence(v: &Option<p::WorkerProcessFence>) -> R<m::WorkerFence> {
    let x = need(v.as_ref())?;
    let f = m::WorkerFence {
        identity: id(&x.identity)?,
        generation: need(x.generation)?,
        token: need(x.fencing_token)?,
    };
    check(f.generation != 0 && f.token > 0)?;
    Ok(f)
}
fn port(v: Option<u32>) -> R<u16> {
    u16::try_from(need(v)?).map_err(|_| "port outside exact range")
}
fn reg(v: &Option<p::WorkerRegistration>) -> R<m::WorkerRegistration> {
    let x = need(v.as_ref())?;
    let shuffle = match &x.shuffle {
        None => None,
        Some(s) => Some(match (s.mode, s.provider.as_ref()) {
            (1, None) => m::WorkerShuffle::Native,
            (2, None) => m::WorkerShuffle::Local,
            (3, Some(v)) => m::WorkerShuffle::Remote(v.clone()),
            _ => return Err("invalid shuffle presence"),
        }),
    };
    let stage = match &x.stage {
        None => None,
        Some(s) => Some(m::StagePreparation {
            mode: match s.mode {
                1 => m::StageMode::ExactVersioned,
                2 => m::StageMode::GovernedContent,
                _ => return Err("invalid stage mode"),
            },
            backend_scope: sha(&s.backend_scope_sha256)?,
            max_source_bytes: need(s.max_source_bytes)?,
            allowed_mime_types: s.allowed_mime_types.clone(),
        }),
    };
    Ok(m::WorkerRegistration {
        identity: id(&x.identity)?,
        host: x.host.clone(),
        http_port: port(x.http_port)?,
        transport_port: port(x.transport_port)?,
        protocol_version: port(x.protocol_version)?,
        rack_id: x.rack_id.clone(),
        data_locality: x.data_locality.clone(),
        result_port: port(x.result_port)?,
        capability_inventory: x.capability_inventory.clone(),
        copy_tls_port: port(x.copy_tls_port)?,
        shuffle,
        cdc_ingest_supported: need(x.cdc_ingest_supported)?,
        stage,
    })
}
fn mutation(x: &p::WorkerMutationRequest) -> R<()> {
    use p::worker_mutation_request::Action;
    let r = route(&x.route)?;
    let deadline = time(&x.absolute_deadline)?;
    let (identity, action) = match need(x.action.as_ref())? {
        Action::Register(a) => {
            let r = reg(&a.registration)?;
            (
                r.identity.clone(),
                m::WorkerAction::Register {
                    mode: m::RegisterMode::Initial,
                    expected: None,
                    registration: r,
                    lease_millis: need(a.lease_millis)?,
                },
            )
        }
        Action::Refresh(a) => {
            let r = reg(&a.registration)?;
            (
                r.identity.clone(),
                m::WorkerAction::Register {
                    mode: m::RegisterMode::Refresh,
                    expected: Some(fence(&a.expected)?),
                    registration: r,
                    lease_millis: need(a.lease_millis)?,
                },
            )
        }
        Action::Replace(a) => {
            let r = reg(&a.registration)?;
            (
                r.identity.clone(),
                m::WorkerAction::Register {
                    mode: m::RegisterMode::Replace,
                    expected: Some(fence(&a.expected_predecessor)?),
                    registration: r,
                    lease_millis: need(a.lease_millis)?,
                },
            )
        }
        Action::Renew(a) => {
            let f = fence(&a.expected)?;
            (
                f.identity.clone(),
                m::WorkerAction::Renew {
                    expected: f,
                    lease_millis: need(a.lease_millis)?,
                },
            )
        }
        Action::MarkReady(a) => {
            let f = fence(&a.expected)?;
            (
                f.identity.clone(),
                m::WorkerAction::MarkReady {
                    expected: f,
                    registration_revision: need(a.registration_revision)?,
                    registration_record_sha256: sha(&a.registration_record_sha256)?,
                },
            )
        }
        Action::BeginDrain(a) => {
            let f = fence(&a.expected)?;
            (
                f.identity.clone(),
                m::WorkerAction::BeginDrain { expected: f },
            )
        }
        Action::Unregister(a) => {
            let f = fence(&a.expected)?;
            (
                f.identity.clone(),
                m::WorkerAction::Unregister { expected: f },
            )
        }
    };
    let intent = m::WorkerIntent {
        scope_id: r.scope_id,
        operation_id: x.operation_id.clone(),
        identity,
        action,
        absolute_deadline: deadline,
    };
    let expected = intent
        .digest()
        .map_err(|_| "invalid original canonical intent")?;
    check(expected == sha(&x.intent_sha256)?)
}
fn log(v: &Option<p::RaftLogId>) -> R<PersistedLogId> {
    let x = need(v.as_ref())?;
    Ok(PersistedLogId {
        term: need(x.term)?,
        node_id: need(x.node_id)?,
        index: need(x.index)?,
    })
}
fn covers(a: PersistedLogId, b: PersistedLogId) -> bool {
    a == b || b.index > a.index && (b.term, b.node_id) >= (a.term, a.node_id)
}
fn lifecycle(v: i32) -> R<m::WorkerLifecycle> {
    match v {
        1 => Ok(m::WorkerLifecycle::Registered),
        2 => Ok(m::WorkerLifecycle::Ready),
        3 => Ok(m::WorkerLifecycle::Draining),
        4 => Ok(m::WorkerLifecycle::Retired),
        _ => Err("unknown lifecycle"),
    }
}
fn lease(v: &Option<p::WorkerLease>) -> R<m::WorkerLeaseRecord> {
    let x = need(v.as_ref())?;
    let l = m::WorkerLeaseRecord {
        fence: fence(&x.fence)?,
        revision: need(x.revision)?,
        registration_revision: need(x.registration_revision)?,
        registration_record_sha256: sha(&x.registration_record_sha256)?,
        lifecycle: lifecycle(x.lifecycle)?,
        expires_at: time(&x.committed_expires_at)?,
    };
    l.canonical_bytes().map_err(|_| "invalid original lease")?;
    Ok(l)
}
fn cut(v: &Option<p::WorkerReadCut>) -> R<(MetaScopeRoute, u64, u64, PersistedLogId)> {
    let x = need(v.as_ref())?;
    let (g, a) = (need(x.generation)?, need(x.activation_version)?);
    check(g != 0 && a != 0 && time(&x.observed_at)? < time(&x.expires_at)?)?;
    Ok((route(&x.route)?, g, a, log(&x.applied)?))
}
fn member(x: &p::WorkerMemberObservation) -> R<m::WorkerMember> {
    need(x.transport_fenced)?;
    let l = lease(&x.lease)?;
    let s = m::WorkerRegistrationRecord {
        fence: l.fence.clone(),
        revision: l.registration_revision,
        registration: reg(&x.registration)?,
        registered_at: time(&x.registered_at)?,
        qualified_worker_pool_id: x.qualified_worker_pool_id.clone(),
    };
    m::WorkerMember::join_records(s, l).map_err(|_| "original static/lease digest differs")
}
fn position(v: &Option<p::WorkerWatchPosition>) -> R<(u64, PersistedLogId)> {
    let x = need(v.as_ref())?;
    let seq = need(x.sequence)?;
    let log = log(&x.producing_log)?;
    check(seq != 0 && log.index != 0)?;
    Ok((seq, log))
}
fn cursor(
    x: &p::WorkerWatchCursor,
    cut: &(MetaScopeRoute, u64, u64, PersistedLogId),
) -> R<(PersistedLogId, Option<(u64, PersistedLogId)>)> {
    let applied = log(&x.applied)?;
    check(
        route(&x.route)? == cut.0
            && need(x.generation)? == cut.1
            && need(x.activation_version)? == cut.2
            && covers(applied, cut.3)
            && !x.sealed_token.is_empty()
            && x.sealed_token.len() <= 4096,
    )?;
    let after = if x.after.is_some() {
        let p = position(&x.after)?;
        check(covers(p.1, applied))?;
        Some(p)
    } else {
        None
    };
    Ok((applied, after))
}
// Receipt vectors deliberately bind to the single prior registered fixture. A standalone reply cannot reconstruct arbitrary original static bytes.
fn receipt_value(r: &p::WorkerMutationReceipt, registration: &m::WorkerRegistration) -> R<()> {
    use p::worker_mutation_receipt::Outcome;
    check(
        !r.operation_id.is_empty() && r.operation_id.len() <= 128 && need(r.applied_revision)? != 0,
    )?;
    sha(&r.intent_sha256)?;
    time(&r.absolute_deadline)?;
    match need(r.outcome.as_ref())? {
        Outcome::Member(a) => {
            let l = lease(&a.lease)?;
            let registered_at = time(&a.registered_at)?;
            check(l.revision == need(r.applied_revision)? && registered_at < l.expires_at)?;
            sha(&a.registration_payload_sha256)?;
            meta_protocol::root::directory::validate_qualified_worker_pool_id(
                a.qualified_worker_pool_id.as_deref(),
            )
            .map_err(|_| "invalid exact Worker pool")?;
            let s = m::WorkerRegistrationRecord {
                fence: l.fence.clone(),
                revision: l.registration_revision,
                registration: registration.clone(),
                registered_at,
                qualified_worker_pool_id: a.qualified_worker_pool_id.clone(),
            };
            m::WorkerMember::join_records(s, l)
                .map_err(|_| "receipt fixture static/pool digest differs")?;
            Ok(())
        }
        Outcome::NotAdmitted(_) => Ok(()),
        Outcome::Rejected(r) => check((1..=7).contains(&r.reason)),
    }
}
fn receipt(x: &p::WorkerMutationResponse, registration: &m::WorkerRegistration) -> R<()> {
    use p::worker_mutation_response::Result as Q;
    let Q::Receipt(r) = need(x.result.as_ref())? else {
        return Err("not receipt");
    };
    receipt_value(r, registration)
}
fn point(x: &p::GetWorkerResponse) -> R<()> {
    use p::get_worker_response::Result as Q;
    use p::worker_point_observation::Value;
    let o = match need(x.result.as_ref())? {
        Q::Observation(o) => o,
        Q::Unavailable(u) => return check((1..=6).contains(&u.reason)),
    };
    let c = cut(&o.cut)?;
    check(!o.worker_id.is_empty())?;
    match need(o.value.as_ref())? {
        Value::Member(m) => {
            let m = member(m)?;
            check(m.fence.identity.worker_id == o.worker_id && m.revision <= c.3.index)
        }
        Value::Absent(_) => Ok(()),
        Value::Fenced(f) => check(fence(&f.expected)?.identity.worker_id == o.worker_id),
    }
}
fn list(x: &p::ListWorkersResponse) -> R<()> {
    use p::list_workers_response::Result as Q;
    use p::worker_list_page::Continuation;
    let Q::Page(page) = need(x.result.as_ref())? else {
        return Err("not page");
    };
    let c = cut(&page.cut)?;
    check(page.members.len() <= 128)?;
    let mut ids = std::collections::BTreeSet::new();
    for item in &page.members {
        let m = member(item)?;
        check(m.revision <= c.3.index && ids.insert(m.fence.identity.worker_id))?;
    }
    match need(page.continuation.as_ref())? {
        Continuation::NextPageToken(t) => check(!t.is_empty() && !page.members.is_empty()),
        Continuation::CompleteWatchCursor(w) => {
            let a = cursor(w, &c)?;
            check(a.0 == c.3)
        }
    }
}
fn watch(x: &p::WatchWorkersResponse) -> R<()> {
    use p::watch_workers_response::Result as Q;
    let page = match need(x.result.as_ref())? {
        Q::Page(page) => page,
        Q::ResyncRequired(_) => return Ok(()),
        Q::Unavailable(u) => return check((1..=6).contains(&u.reason)),
    };
    let c = cut(&page.cut)?;
    let more = need(page.has_more)?;
    check(page.events.len() <= 128 && (!more || !page.events.is_empty()))?;
    let mut prev: Option<(u64, PersistedLogId)> = None;
    for e in &page.events {
        let pos = position(&e.position)?;
        let l = lease(&e.lease)?;
        let fenced = need(e.transport_fenced)?;
        let changed = need(e.registration_changed)?;
        check(
            covers(pos.1, c.3)
                && if fenced {
                    !changed && l.revision < pos.1.index
                } else {
                    l.revision == pos.1.index && changed == (l.registration_revision == l.revision)
                },
        )?;
        if let Some(old) = prev {
            check(old.0.checked_add(1) == Some(pos.0) && old.1 != pos.1 && covers(old.1, pos.1))?;
        }
        prev = Some(pos);
    }
    let (applied, after) = cursor(need(page.next.as_ref())?, &c)?;
    if prev.is_some() {
        check(after == prev)?
    }
    if more {
        check(prev.is_some_and(|p| p.1 == applied))
    } else {
        check(applied == c.3)
    }
}
fn resolve(x: &p::ResolveWorkerOperationResponse, registration: &m::WorkerRegistration) -> R<()> {
    use p::resolve_worker_operation_response::Result as Q;
    match need(x.result.as_ref())? {
        Q::Absent(a) => {
            cut(&a.cut)?;
            check(!a.operation_id.is_empty() && a.operation_id.len() <= 128)?;
            sha(&a.intent_sha256)?;
            Ok(())
        }
        Q::Receipt(r) => {
            use p::worker_mutation_receipt::Outcome;
            match need(r.outcome.as_ref())? {
                Outcome::NotAdmitted(_) => return Err("ephemeral outcome"),
                Outcome::Rejected(v) if v.reason == 1 || v.reason == 4 => {
                    return Err("ephemeral rejection")
                }
                _ => (),
            }
            receipt_value(r, registration)
        }
        Q::Unavailable(u) => check((1..=6).contains(&u.reason)),
    }
}
fn opaque(x: &[u8], max: usize) -> R<()> {
    check(!x.is_empty() && x.len() <= max)
}
fn page_limits(n: Option<u32>, b: Option<u32>) -> R<()> {
    check((1..=128).contains(&need(n)?) && (1..=8 * 1024 * 1024).contains(&need(b)?))
}
fn list_request(x: &p::ListWorkersRequest) -> R<()> {
    use p::list_workers_request::Start;
    route(&x.route)?;
    time(&x.absolute_deadline)?;
    page_limits(x.max_members, x.max_response_bytes)?;
    match need(x.start.as_ref())? {
        Start::Fresh(_) => {
            if x.minimum_applied.is_some() {
                log(&x.minimum_applied)?;
            }
            Ok(())
        }
        Start::PageToken(t) => {
            check(x.minimum_applied.is_none())?;
            opaque(t, 4096)
        }
    }
}
fn watch_request(x: &p::WatchWorkersRequest) -> R<()> {
    let r = route(&x.route)?;
    time(&x.absolute_deadline)?;
    page_limits(x.max_events, x.max_response_bytes)?;
    let c = need(x.cursor.as_ref())?;
    let g = need(c.generation)?;
    let a = need(c.activation_version)?;
    check(g != 0 && a != 0)?;
    cursor(c, &(r, g, a, log(&c.applied)?))?;
    Ok(())
}
fn point_request(x: &p::GetWorkerRequest) -> R<()> {
    route(&x.route)?;
    time(&x.absolute_deadline)?;
    check(
        !x.worker_id.is_empty()
            && x.worker_id.chars().count() <= 128
            && !x.worker_id.contains('\0'),
    )?;
    if x.expected.is_some() {
        check(fence(&x.expected)?.identity.worker_id == x.worker_id)?;
    }
    if x.minimum_applied.is_some() {
        log(&x.minimum_applied)?;
    }
    Ok(())
}
fn resolve_request(x: &p::ResolveWorkerOperationRequest) -> R<()> {
    route(&x.route)?;
    time(&x.absolute_deadline)?;
    opaque(&x.operation_id, 128)?;
    sha(&x.intent_sha256)?;
    Ok(())
}
// Exact bytes are a property of these golden vectors. The product RPC
// transport separately accepts ordinary protobuf field order and evolution.
fn exact<T: Message + Default>(raw: &[u8]) -> R<(T, Vec<u8>)> {
    let message = T::decode(raw).map_err(|_| "invalid generated bytes")?;
    let encoded = message.encode_to_vec();
    check(encoded == raw)?;
    Ok((message, encoded))
}

fn round_trip<T: Message + Default>(
    raw: &[u8],
    validate: impl FnOnce(&T) -> R<()>,
) -> (Vec<u8>, R<()>) {
    // Even a negative vector must decode and round-trip. Only a semantic
    // refusal is evidence for the expected negative classification.
    let (message, encoded) = exact(raw).expect("generated vector failed its exact round trip");
    (encoded, validate(&message))
}

fn check_raw_cases(original: &[u8], request: p::WorkerMutationRequest) {
    let mut unknown = original.to_vec();
    unknown.extend([0xf8, 0x3e, 1]);
    let mut duplicate = original.to_vec();
    duplicate.extend(
        p::WorkerMutationRequest {
            action: request.action,
            ..Default::default()
        }
        .encode_to_vec(),
    );
    for raw in [unknown, duplicate] {
        // Both are parseable protobuf. They must still fail the stricter
        // exact-byte comparison used only for these historical controls.
        p::WorkerMutationRequest::decode(raw.as_slice()).unwrap();
        assert!(exact::<p::WorkerMutationRequest>(&raw).is_err());
    }
}

fn hex(v: &[u8]) -> String {
    v.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    assert_eq!(s.len() % 2, 0);
    s.as_bytes()
        .chunks_exact(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}

fn main() {
    let a: Vec<_> = std::env::args().collect();
    let src = std::fs::read_to_string(&a[1]).unwrap();
    let original = unhex(src.lines().next().unwrap().split('\t').nth(3).unwrap());
    let first = p::WorkerMutationRequest::decode(original.as_slice()).unwrap();
    let Some(p::worker_mutation_request::Action::Register(initial)) = &first.action else {
        panic!("first registration fixture")
    };
    let registered = reg(&initial.registration).unwrap();
    let mut returned = String::new();
    let mut counts = [0; 2];
    for line in src.lines() {
        let [name, kind, expected, body]: [&str; 4] =
            line.split('\t').collect::<Vec<_>>().try_into().unwrap();
        let raw = unhex(body);
        let (encoded, result) = match kind {
            "mutation" => round_trip(&raw, mutation),
            "receipt" => round_trip(&raw, |r| receipt(r, &registered)),
            "point" => round_trip(&raw, point),
            "list" => round_trip(&raw, list),
            "watch" => round_trip(&raw, watch),
            "resolve" => round_trip(&raw, |r| resolve(r, &registered)),
            "list-request" => round_trip(&raw, list_request),
            "watch-request" => round_trip(&raw, watch_request),
            "point-request" => round_trip(&raw, point_request),
            "resolve-request" => round_trip(&raw, resolve_request),
            _ => panic!("unknown fixture type {kind}"),
        };
        let accepted = result.is_ok();
        assert_eq!(
            accepted,
            expected.parse::<bool>().unwrap(),
            "{name}: {result:?}"
        );
        counts[usize::from(!accepted)] += 1;
        returned.push_str(&format!("{name}\t{kind}\t{accepted}\t{}\n", hex(&encoded)));
    }
    assert_eq!(counts, [29, 37]);
    check_raw_cases(&original, first);
    std::fs::write(&a[2], returned).unwrap();
    let hash = Sha256::digest(src.as_bytes());
    println!("Registry semantic results: 29 accepted, 37 rejected, 2 exact-byte controls. Vector SHA-256 {}", hex(&hash));
}

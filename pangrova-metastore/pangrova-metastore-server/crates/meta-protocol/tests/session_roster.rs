//! Exercise the public active-session roster, not query admission or retained operation receipts.
use std::collections::BTreeMap;

use meta_protocol::command::InstantValue;
use meta_protocol::source::session::{
    plan_open, sql_tenant_roster_key, SqlOwner, SqlProperties, SqlSessionCell, SqlSessionHead,
    SqlTenantRoster,
};

const TENANT: &str = "tenant-main";
const PRINCIPAL_CAP: usize = 8;
const TENANT_CAP: usize = 128;

type Population = BTreeMap<[u8; 16], SqlSessionHead>;

fn clock(second: i64) -> InstantValue {
    InstantValue {
        epoch_second: second,
        nano: 0,
    }
}

fn session(
    serial: u128,
    owner_index: usize,
    now: InstantValue,
    lifetime_sec: u64,
) -> SqlSessionHead {
    let owner = SqlOwner {
        tenant: TENANT.into(),
        principal: format!("account-{owner_index}"),
    };
    let id = serial.to_be_bytes();
    let mut key = [0; 32];
    key[16..].copy_from_slice(&id);
    plan_open(
        &owner,
        id,
        key,
        SqlProperties(vec![]),
        lifetime_sec * 1000,
        now,
    )
    .unwrap()
    .0
}

// Reload through the original record codec, then compare identities against a plain independent ledger.
fn reload(
    roster: SqlTenantRoster,
    expected: &Population,
    revision: u64,
) -> (SqlTenantRoster, usize) {
    let cell = SqlSessionCell::TenantRoster(roster);
    let bytes = cell.encode(revision).unwrap();
    assert_eq!(
        cell.key(7).unwrap(),
        sql_tenant_roster_key(7, TENANT).unwrap()
    );
    let (actual_revision, SqlSessionCell::TenantRoster(decoded)) =
        SqlSessionCell::decode(&bytes).unwrap()
    else {
        panic!("round trip did not retain the session-roster kind");
    };
    assert_eq!(actual_revision, revision);
    assert_eq!(decoded.active.len(), expected.len());
    for (member, (id, original)) in decoded.active.iter().zip(expected.iter()) {
        assert_eq!(&member.session_id, id);
        member.require_head(original).unwrap();
    }
    (decoded, bytes.len())
}

#[test]
fn active_roster_remains_exact_through_open_close_expiry_and_record_reload() {
    let mut roster = SqlTenantRoster::empty(TENANT).unwrap();
    let mut population = Population::new();
    let mut serial = 0u128;
    let mut admitted = 0;
    let mut expired = 0;
    let mut closed = 0;
    let mut owner_limited = 0;
    let mut tenant_limited_only = 0;
    let mut peak = 0;
    let mut peak_bytes = 0;

    // Eighteen accounts compete for 16 accounts' worth of slots. Rotate the first account each turn.
    for round in 0..32usize {
        let now = clock(100 + round as i64);
        let before_expiry = population.len();
        population.retain(|_, head| head.expires_at > now);
        expired += before_expiry - population.len();
        if let Some((id, head)) = population
            .iter()
            .next()
            .map(|(id, head)| (*id, head.clone()))
        {
            roster = roster.close(&head, now).unwrap();
            population.remove(&id);
            closed += 1;
        }

        for offset in 0..18 {
            let owner = (round + offset) % 18;
            for n in 0..=PRINCIPAL_CAP {
                serial += 1;
                let head = session(serial, owner, now, 1 + ((round + n) % 4) as u64);
                let owner_usage = population
                    .values()
                    .filter(|other| other.owner.principal == head.owner.principal)
                    .count();
                let result = roster.admit(&head, now);
                if owner_usage == PRINCIPAL_CAP || population.len() == TENANT_CAP {
                    assert!(result.is_err(), "accepted beyond original quota");
                    if owner_usage == PRINCIPAL_CAP {
                        owner_limited += 1;
                    } else {
                        tenant_limited_only += 1;
                    }
                } else {
                    roster = result.unwrap();
                    assert!(population.insert(head.session_id, head).is_none());
                    admitted += 1;
                    peak = peak.max(population.len());
                }
            }
        }
        let (reloaded, encoded_len) = reload(roster, &population, round as u64 + 1);
        roster = reloaded;
        peak_bytes = peak_bytes.max(encoded_len);
    }
    assert_eq!(peak, TENANT_CAP);
    assert!(
        peak_bytes < 8192,
        "a bounded active roster exceeded its existing record envelope"
    );
    assert!(admitted > 8 * TENANT_CAP && closed > 0 && expired > 0);
    assert!(owner_limited > 0 && tenant_limited_only > 0);

    // At the exact final expiry boundary a new OPEN must retain none of the previous population.
    let now = population
        .values()
        .map(|head| head.expires_at)
        .max()
        .unwrap();
    let next = session(serial + 1, 0, now, 1);
    let roster = roster.admit(&next, now).unwrap();
    let expected = Population::from([(next.session_id, next)]);
    let _ = reload(roster, &expected, 33);
    println!(
        "attempts={serial} accepted={admitted} expired={expired} closed={closed} \
         owner_limited={owner_limited} tenant_limited_only={tenant_limited_only} \
         peak_active={peak} peak_record_bytes={peak_bytes}"
    );
}

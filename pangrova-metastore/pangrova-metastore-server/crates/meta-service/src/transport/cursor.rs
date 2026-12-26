//! Stateless process-local Watch cursor authentication. It is not a bearer
//! grant: actual current actor/root/route must still be re-read before use.
//! One approved AWS-LC HMAC-SHA256 key per actual host lifecycle, generated
//! from the same configured Rustls CryptoProvider; old leader/restart seals
//! cannot authorize a different process. Fixed monotonic expiry is authenticated.
use aws_lc_rs::hmac;
use meta_protocol::{command_model::InstantValue, rpc as wire};
use meta_raft::state_machine::{WorkerReadActorIdentity, read_deadline::ReadDeadline};
use prost::Message;
use std::{io, sync::Arc, time::Instant};
const PREFIX: usize = 1 + 12 + 12 + 8;
const TAG: usize = 32;
fn instant_bytes(out: &mut Vec<u8>, t: InstantValue) {
    out.extend(t.epoch_second.to_be_bytes());
    out.extend(t.nano.to_be_bytes());
}
fn parse_instant(b: &[u8]) -> Option<InstantValue> {
    if b.len() != 12 {
        return None;
    }
    let t = InstantValue {
        epoch_second: i64::from_be_bytes(b[..8].try_into().ok()?),
        nano: u32::from_be_bytes(b[8..].try_into().ok()?),
    };
    t.validate().ok()?;
    Some(t)
}
pub struct ReadCursorSeal {
    key: hmac::Key,
    origin: Instant,
    provider: Arc<rustls::crypto::CryptoProvider>,
}
impl ReadCursorSeal {
    pub fn new(provider: Arc<rustls::crypto::CryptoProvider>) -> io::Result<Self> {
        let mut key = [0u8; 32];
        provider
            .secure_random
            .fill(&mut key)
            .map_err(|_| io::Error::other("read cursor secure random unavailable"))?;
        let seal = Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, &key),
            origin: Instant::now(),
            provider,
        };
        key.fill(0);
        Ok(seal)
    }
    pub(crate) fn random_token(&self) -> io::Result<[u8; 32]> {
        let mut b = [0u8; 32];
        self.provider
            .secure_random
            .fill(&mut b)
            .map_err(|_| io::Error::other("read session secure random unavailable"))?;
        Ok(b)
    }
    fn signed_bytes(
        domain: &[u8],
        data: &[u8],
        identity: &[u8],
        prefix: &[u8],
    ) -> io::Result<Vec<u8>> {
        if data.len() > 16384 || identity.len() > 2048 || prefix.len() != PREFIX {
            return Err(io::Error::other("read cursor seal input capacity"));
        }
        let mut p = domain.to_vec();
        p.extend((data.len() as u32).to_be_bytes());
        p.extend(data);
        p.extend((identity.len() as u32).to_be_bytes());
        p.extend(identity);
        p.extend(prefix);
        Ok(p)
    }
    pub(crate) fn issue(
        &self,
        cursor: &wire::WorkerWatchCursor,
        actor: &WorkerReadActorIdentity,
        observed: InstantValue,
        expiry: InstantValue,
        now: InstantValue,
        deadline: ReadDeadline,
    ) -> io::Result<Vec<u8>> {
        let mut canonical = cursor.clone();
        canonical.sealed_token.clear();
        self.issue_bytes(
            b"PANGROVA-META-WORKER-WATCH-SEAL-V1\0",
            &canonical.encode_to_vec(),
            &actor.seal_binding(),
            observed,
            expiry,
            now,
            deadline,
        )
    }
    pub(crate) fn issue_bytes(
        &self,
        domain: &[u8],
        data: &[u8],
        identity: &[u8],
        observed: InstantValue,
        expiry: InstantValue,
        now: InstantValue,
        deadline: ReadDeadline,
    ) -> io::Result<Vec<u8>> {
        observed
            .validate()
            .map_err(|_| io::Error::other("read cursor observed time invalid"))?;
        expiry
            .validate()
            .map_err(|_| io::Error::other("read cursor expiry invalid"))?;
        if now < observed || expiry != deadline.absolute_deadline() {
            return Err(io::Error::other("read cursor wall bound invalid"));
        }
        deadline
            .check(now, Some(observed))
            .map_err(|_| io::Error::other("read cursor original deadline expired"))?;
        let end = deadline
            .monotonic_end()
            .into_std()
            .checked_duration_since(self.origin)
            .ok_or_else(|| io::Error::other("read cursor monotonic origin invalid"))?;
        if deadline.remaining_monotonic().is_zero() {
            return Err(io::Error::other("read cursor expiry"));
        }
        let n = u64::try_from(end.as_nanos())
            .map_err(|_| io::Error::other("read cursor monotonic overflow"))?;
        let mut token = vec![1];
        instant_bytes(&mut token, observed);
        instant_bytes(&mut token, expiry);
        token.extend(n.to_be_bytes());
        let tag = hmac::sign(
            &self.key,
            &Self::signed_bytes(domain, data, identity, &token)?,
        );
        token.extend(tag.as_ref());
        Ok(token)
    }
    pub(crate) fn verify(
        &self,
        cursor: &wire::WorkerWatchCursor,
        actor: &WorkerReadActorIdentity,
        now: InstantValue,
    ) -> bool {
        let mut canonical = cursor.clone();
        canonical.sealed_token.clear();
        self.verify_bytes(
            b"PANGROVA-META-WORKER-WATCH-SEAL-V1\0",
            &canonical.encode_to_vec(),
            &actor.seal_binding(),
            &cursor.sealed_token,
            now,
        )
    }
    pub(crate) fn verify_bytes(
        &self,
        domain: &[u8],
        canonical: &[u8],
        identity: &[u8],
        token: &[u8],
        now: InstantValue,
    ) -> bool {
        if token.len() != PREFIX + TAG {
            return false;
        }
        let (prefix, tag) = token.split_at(PREFIX);
        if prefix[0] != 1 {
            return false;
        }
        let Ok(data) = Self::signed_bytes(domain, canonical, identity, prefix) else {
            return false;
        };
        if hmac::verify(&self.key, &data, tag).is_err() {
            return false;
        }
        let Some(observed) = parse_instant(&prefix[1..13]) else {
            return false;
        };
        let Some(expiry) = parse_instant(&prefix[13..25]) else {
            return false;
        };
        let Ok(n) = <[u8; 8]>::try_from(&prefix[25..33]) else {
            return false;
        };
        if now.validate().is_err()
            || now.nano % 1000 != 0
            || now < observed
            || now >= expiry
            || expiry <= observed
        {
            return false;
        }
        self.origin.elapsed().as_nanos() < u128::from(u64::from_be_bytes(n))
    }
}

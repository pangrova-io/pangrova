// SPDX-License-Identifier: Apache-2.0
//! Opaque continuations, never authority: the next page rechecks the term and current authorization revision.
use crate::transport::ReadCursorSeal;
use meta_protocol::{
    command::MetaScopeRoute, coordinator::CoordinatorFence, source::generated::TenantPosition,
};
use meta_raft::replica::ReadFailure;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Eq, PartialEq)]
pub(super) struct Scope(
    pub [u8; 32],
    pub MetaScopeRoute,
    pub CoordinatorFence,
    pub i64,
);

struct Position {
    scope: Scope,
    acl: u64,
    point: TenantPosition,
    until: Instant,
}
pub(super) struct Cursors {
    generator: Arc<ReadCursorSeal>,
    saved: Mutex<HashMap<[u8; 32], Position>>,
    capacity: usize,
}
impl Cursors {
    pub(super) fn new(generator: Arc<ReadCursorSeal>, slots: usize) -> Self {
        Self {
            generator,
            saved: Mutex::new(HashMap::new()),
            capacity: slots.saturating_mul(4),
        }
    }
    pub(super) fn resolve(
        &self,
        token: &[u8],
        scope: &Scope,
    ) -> Result<(u64, TenantPosition), ReadFailure> {
        let key: &[u8; 32] = token.try_into().map_err(|_| ReadFailure::Unavailable)?;
        let mut saved = self.saved.lock().map_err(|_| ReadFailure::Unavailable)?;
        let now = Instant::now();
        saved.retain(|_, v| v.until > now);
        let v = saved
            .get(key)
            .filter(|v| v.scope == *scope)
            .ok_or(ReadFailure::Unavailable)?;
        Ok((v.acl, v.point.clone()))
    }
    pub(super) fn save(
        &self,
        scope: Scope,
        acl: u64,
        point: TenantPosition,
        previous: Option<&[u8]>,
    ) -> Result<Vec<u8>, ReadFailure> {
        let mut saved = self.saved.lock().map_err(|_| ReadFailure::Unavailable)?;
        let now = Instant::now();
        saved.retain(|_, v| v.until > now);
        if let Some(old) = previous {
            let old: &[u8; 32] = old.try_into().map_err(|_| ReadFailure::Unavailable)?;
            if saved
                .get(old)
                .is_some_and(|v| v.scope == scope && v.acl == acl)
            {
                saved.remove(old);
            }
        }
        if saved.len() >= self.capacity {
            return Err(ReadFailure::Unavailable);
        }
        let key = self
            .generator
            .random_token()
            .map_err(|_| ReadFailure::Unavailable)?;
        if saved.contains_key(&key) {
            return Err(ReadFailure::Unavailable);
        }
        saved.insert(
            key,
            Position {
                scope,
                acl,
                point,
                until: now + Duration::from_secs(120),
            },
        );
        Ok(key.to_vec())
    }
}

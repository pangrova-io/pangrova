// SPDX-License-Identifier: Apache-2.0
//! Issuer-only terminal candidates. Terminal rows are immutable. Pinning their
//! revisions to the first applied index excludes all later commits, including
//! those whose keys would sort before an already consumed cursor.
use super::*;
use meta_protocol::{command::InstantValue, source::transport::SourceTransportActor};
use meta_storage::{ScanStart, StateFamily};

const MAX_PAGE: u32 = 16;

#[derive(Clone, Debug)]
pub struct QueryAuditListing {
    pub source_route: MetaScopeRoute,
    pub execution_route: MetaScopeRoute,
    pub owner: sql::SqlOwner,
    pub authorization_revision: u64,
    pub limit: u32,
    pub through_revision: Option<u64>,
    pub after_query_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct QueryAuditCandidate {
    pub query_id: String,
    pub primary_revision: u64,
    pub original_key: [u8; 32],
    pub terminal_event_id: [u8; 16],
}

#[derive(Clone, Debug)]
pub struct QueryAuditPage {
    pub through_revision: u64,
    pub candidates: Vec<QueryAuditCandidate>,
    pub has_more: bool,
    pub valid_through: InstantValue,
}

impl QueryAuditListing {
    pub fn valid(&self) -> bool {
        self.authorization_revision > 0
            && (1..=MAX_PAGE).contains(&self.limit)
            && matches!(
                (&self.after_query_id, self.through_revision),
                (None, None) | (Some(_), Some(1..))
            )
            && self.after_query_id.as_ref().is_none_or(|id| {
                state::execution_owner_scope(id).is_ok_and(|scope| scope == EXECUTION_OWNER_SCOPE)
            })
            && journal::query_idempotency_prefix(1, &self.owner.principal).is_ok()
            && AclIdentity::Membership(self.owner.tenant.clone(), self.owner.principal.clone())
                .key(1)
                .is_ok()
    }
}

pub fn list_query_terminal_audits(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    intent: &QueryAuditListing,
    actor: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<QueryAuditPage>> {
    if !intent.valid()
        || applied.index == 0
        || intent.through_revision.is_some_and(|v| v > applied.index)
    {
        return Ok(None);
    }
    let mut selected = selected_for_read(view, generation, applied, membership, limits);
    let Some((floor, max)) = journal_reader(
        &mut selected,
        &intent.source_route,
        &intent.execution_route,
        &intent.owner,
        actor,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    if selected.acl(AclIdentity::AuthorizationRevision)?
        != Some(AclCell::AuthorizationRevision(
            intent.authorization_revision,
        ))
    {
        return Ok(None);
    }
    page(&mut selected, intent, max, floor)
}

fn page(
    selected: &mut Selected<'_, '_>,
    intent: &QueryAuditListing,
    max: u64,
    valid_through: InstantValue,
) -> io::Result<Option<QueryAuditPage>> {
    let horizon = intent.through_revision.unwrap_or(selected.previous);
    let principal = &intent.owner.principal;
    let g = selected.generation;
    let prefix = journal::query_idempotency_prefix(g, principal).map_err(err)?;
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let after = if let Some(id) = &intent.after_query_id {
        let Some((revision, primary)) = selected_record(selected, id, max)? else {
            return Ok(None);
        };
        if revision > horizon
            || owner_and_subject(&primary).1 != &intent.owner
            || primary.accepted().is_none_or(|v| v.terminal.is_none())
        {
            return Ok(None);
        }
        let index = QueryJournalIdempotency::for_record(&primary, max).map_err(err)?;
        let digest = index.idempotency_key_sha256;
        if selected_index(selected, principal, digest)? != Some((revision, index)) {
            return Ok(None);
        }
        Some(journal::query_idempotency_key(g, principal, digest).map_err(err)?)
    } else {
        None
    };
    let start = after
        .as_deref()
        .map_or(ScanStart::Inclusive(&prefix), ScanStart::Exclusive);
    let mut cursor = selected
        .view
        .state_cursor(StateFamily::Auxiliary, start, Some(&end))
        .map_err(err)?;
    let mut result = QueryAuditPage {
        through_revision: horizon,
        candidates: Vec::with_capacity(intent.limit as usize),
        has_more: false,
        valid_through,
    };
    loop {
        let chunk = cursor
            .next_page(MAX_PAGE as usize, SOURCE_PAGE_BYTES)
            .map_err(err)?;
        if chunk.has_more && chunk.records.is_empty() {
            return Err(err("journal reverse-index scan stalled"));
        }
        for row in chunk.records {
            if !row.key.starts_with(&prefix) {
                return Err(err("journal reverse-index escaped principal"));
            }
            if !selected.has_record_capacity() {
                return Ok(None);
            }
            let Some(value) =
                selected.cache_preimage((Family::Auxiliary, row.key.clone()), Some(row.value))?
            else {
                return Ok(None);
            };
            let (ir, index) = QueryJournalIdempotency::decode(value).map_err(err)?;
            prior(ir, selected.previous)?;
            let digest = index.idempotency_key_sha256;
            if index.principal != *principal
                || journal::query_idempotency_key(g, principal, digest).map_err(err)? != row.key
            {
                return Err(err("journal candidate index identity mismatch"));
            }
            let Some((pr, primary)) = selected_record(selected, &index.query_id, max)? else {
                if selected.exhausted {
                    return Ok(None);
                }
                return Err(err("journal candidate primary missing"));
            };
            if pr != ir || QueryJournalIdempotency::for_record(&primary, max).map_err(err)? != index
            {
                return Err(err("journal candidate primary/index mismatch"));
            }
            if pr > horizon || owner_and_subject(&primary).1 != &intent.owner {
                continue;
            }
            let Some(terminal) = primary.accepted().and_then(|v| v.terminal.as_ref()) else {
                continue;
            };
            if result.candidates.len() == intent.limit as usize {
                result.has_more = true;
                return Ok(Some(result));
            }
            result.candidates.push(QueryAuditCandidate {
                query_id: index.query_id,
                original_key: digest,
                primary_revision: pr,
                terminal_event_id: terminal.event_id,
            });
        }
        if !chunk.has_more {
            return Ok((!selected.exhausted).then_some(result));
        }
    }
}

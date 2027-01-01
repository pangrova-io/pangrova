//! Deterministic namespace ownership and allocation registration. Reads and
//! writes select the same authority. All comparisons and updates are staged
//! into the caller's single apply batch under the execution owner fence.
mod authority;
mod proof;
pub(crate) use proof::dispatched;
pub use proof::Evidence;
mod ledger;
use crate::{
    preimage::{err, need, prior},
    CommittedCapacity,
};
pub use ledger::Scope;
use meta_protocol::{
    command::{InstantValue, TypedResponse},
    root::directory::SHUFFLE_CUSTODY_SCOPE,
    shuffle::{
        record::{validate_relative_record, Allocation, Key, Receipt, Refusal, Row},
        registration::{Action, Authority, Digest, Intent, Owner, Registration, ShuffleCommand},
    },
    state::{self, AnchorState},
    storage::{CodecError, MembershipLimits, PersistedLogId},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;

type Plan<T> = io::Result<Result<T, Refusal>>;

pub struct Selection<'view, 'db, 'batch> {
    pub view: &'view ReadView<'db>,
    pub g: u64,
    pub before: PersistedLogId,
    pub at: InstantValue,
    pub batch: &'batch mut AtomicBatch,
}

pub enum Query {
    Prepare(Option<Owner>),
    Proof(Owner, bool, Option<Digest>),
    Scope(String),
    Next(String),
    Page(String, Digest),
    Live(Owner),
    Allocation(String),
    Original([u8; 16], Digest),
}

pub enum Observation {
    Activation(u64),
    Live(InstantValue, u8),
    Proof(Evidence),
    Scope(Option<Scope>),
    Next(Option<String>),
    Page(Option<Vec<u8>>),
    Allocation(Option<Allocation>),
    Original(Box<Receipt>),
}

impl Selection<'_, '_, '_> {
    fn capture(&mut self, family: Family, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let raw = self.view.read(family, key).map_err(err)?;
        self.batch
            .compare_shared(family, key, raw.as_deref())
            .map_err(err)?;
        Ok(raw)
    }
    fn get(&mut self, key: Result<Vec<u8>, CodecError>) -> io::Result<Option<Vec<u8>>> {
        self.capture(Family::State, &key.map_err(err)?)
    }
    fn row(&mut self, key: Key<'_>) -> io::Result<Option<Row>> {
        Ok(self.record(key)?.map(|v| v.row))
    }
    fn record(
        &mut self,
        key: Key<'_>,
    ) -> io::Result<Option<meta_protocol::shuffle::record::Record>> {
        let k = key.encode(self.g).map_err(err)?;
        let Some(raw) = self.capture(Family::State, &k)? else {
            return Ok(None);
        };
        let record = validate_relative_record(false, &k[9..], &raw).map_err(err)?;
        prior(record.revision, self.before.index)?;
        Ok(Some(record))
    }
    fn live(&mut self, owner: &Owner) -> io::Result<bool> {
        Ok(self.expiry(owner)?.is_some())
    }
    fn expiry(&mut self, owner: &Owner) -> io::Result<Option<(InstantValue, u8)>> {
        Ok(self.live_anchor(owner)?.map(|row| (row.anchor.expires_at, row.recovery_drain_state)))
    }

    fn live_anchor(&mut self, owner: &Owner) -> io::Result<Option<AnchorState>> {
        let Some(raw) = self.get(state::authoritative_anchor_key(self.g, &owner.query))? else {
            return Ok(None);
        };
        let (cut, row) = AnchorState::decode(&raw).map_err(err)?;
        prior(cut, self.before.index)?;
        Ok(owner.live(&row, self.at).then_some(row))
    }
    /// Select the allocation inventory in the same batch as the execution fence.
    pub(crate) fn cleanup_phase(&mut self, query: &str) -> io::Result<Option<u8>> {
        match self.scope(query)? {
            Some(scope) => Ok(Some(scope.book.phase)),
            None if self.row(Key::Scope(query))?.is_none() => Ok(None),
            None => Err(err("shuffle owner has no allocation inventory")),
        }
    }

    fn namespace(&mut self, auth: &Authority) -> io::Result<bool> {
        let Some(Row::Namespace(ns)) = self.row(Key::Namespace)? else {
            return Ok(false);
        };
        Ok(ns.digest().map_err(err)? == auth.namespace)
    }
    fn original(
        &mut self,
        auth: &Authority,
        operation: &[u8; 16],
        digest: &Digest,
    ) -> Plan<Option<Box<Receipt>>> {
        let Some(Row::Original(v)) = self.row(Key::Original(operation))? else {
            return Ok(Ok(None));
        };
        let issued = &v.intent.authority;
        if v.require_original(operation, digest).is_err()
            || auth.actor != issued.actor
            || auth.namespace != issued.namespace
            || auth.custody != issued.custody
            || auth.execution != issued.execution
            || auth.process != issued.process
            || auth.enrollment != issued.enrollment
        {
            return Ok(Err(Refusal::Conflict));
        }
        if let Some(result) = &v.allocation {
            if !self.live(&result.binding.owner)? {
                return Ok(Err(Refusal::Permission));
            }
        }
        Ok(Ok(Some(v)))
    }
    pub fn inspect(
        &mut self,
        auth: &Authority,
        certificate: Digest,
        limits: MembershipLimits,
        query: Query,
    ) -> Plan<Observation> {
        let principal = match &query {
            Query::Prepare(value) => value.clone(),
            Query::Proof(owner, true, _) => Some(owner.clone()),
            Query::Original(operation, _) => match self.row(Key::Original(operation))? {
                Some(Row::Original(r)) => match r.intent.action {
                    Action::Proof(change) => Some(change.proof.owner),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        let (activation, horizon) =
            match self.authorize(auth, certificate, limits, principal.as_ref())? {
                Ok(v) => v,
                Err(r) => return Ok(Err(r)),
            };
        if matches!(query, Query::Prepare(_)) {
            return Ok(Ok(Observation::Activation(activation)));
        }
        if principal.is_none() && !self.namespace(auth)? {
            return Ok(Err(Refusal::Permission));
        }
        match query {
            Query::Proof(owner, coordinator, page) => Ok(self
                .evidence(
                    &owner,
                    page,
                    coordinator.then_some((auth, certificate, horizon)),
                )?
                .map(Observation::Proof)),
            Query::Prepare(_) => Ok(Ok(Observation::Activation(activation))),
            Query::Live(owner) => Ok(self
                .expiry(&owner)?
                .map(|(t, r)| Observation::Live(t, r))
                .ok_or(Refusal::Permission)),
            Query::Scope(query) => Ok(Ok(Observation::Scope(self.scope(&query)?))),
            Query::Next(after) => Ok(Ok(Observation::Next(self.next(&after)?))),
            Query::Page(query, digest) => Ok(Ok(Observation::Page(
                match self.row(Key::Page(&query, digest))? {
                    Some(Row::Page(v)) => Some(v.data),
                    _ => None,
                },
            ))),
            Query::Allocation(id) => {
                let Some(Row::Allocation(binding)) = self.row(Key::Allocation(&id))? else {
                    return Ok(Ok(Observation::Allocation(None)));
                };

                let Some(Row::Scope(owner, cleanup_expires_ms)) =
                    self.row(Key::Scope(&binding.owner.query))?
                else {
                    return Err(err("missing shuffle query scope"));
                };
                let inverse =
                    self.row(Key::Generation(&owner.query, binding.stage, binding.epoch))?;
                if binding.owner.query != owner.query
                    || binding.owner.token > owner.token
                    || cleanup_expires_ms < binding.expires_ms
                    || !matches!(inverse,Some(Row::Generation{shuffle,..}) if shuffle == id)
                {
                    return Err(err("inconsistent shuffle allocation"));
                }
                let binding = Registration { owner, ..binding };
                Ok(Ok(Observation::Allocation(Some(Allocation {
                    binding,
                    cleanup_expires_ms,
                }))))
            }
            Query::Original(op, digest) => match self.original(auth, &op, &digest)? {
                Ok(Some(r)) => Ok(Ok(Observation::Original(r))),
                Ok(None) => Ok(Err(Refusal::Conflict)),
                Err(r) => Ok(Err(r)),
            },
        }
    }

    fn register(&mut self, request: &Registration, writes: &mut Vec<Row>) -> Plan<Allocation> {
        // Cleanup still needs a live owner after the terminal admission seal.
        if !self.live_anchor(&request.owner)?.is_some_and(|row| {
            !row.shuffle_sealed && row.recovery_drain_state == 0
        }) {
            return Ok(Err(Refusal::Permission));
        }
        let now = i128::from(self.at.epoch_second) * 1000 + i128::from(self.at.nano / 1_000_000);
        if i128::from(request.expires_ms) <= now {
            return Ok(Err(Refusal::Expired));
        }
        let owner = &request.owner;
        let cleanup_expires_ms = match self.row(Key::Scope(&owner.query))? {
            None => request.expires_ms,
            Some(Row::Scope(active, expires)) if active == *owner || active.token < owner.token => {
                expires.max(request.expires_ms)
            }
            _ => return Ok(Err(Refusal::Conflict)),
        };
        let current = self.row(Key::Allocation(&request.shuffle))?;
        // The binding survives cleanup. A fresh query has no generation row and
        // must still be denied ownership of the old prefix.
        if let Some(Row::Allocation(old)) = &current {
            if old.owner.query != owner.query || old.owner.token > owner.token {
                return Ok(Err(Refusal::Permission));
            }
        }
        let generation = self.row(Key::Generation(&owner.query, request.stage, request.epoch))?;
        let binding = match (current, generation) {
            (None, None) => {
                writes.push(Row::Generation {
                    query: owner.query.clone(),
                    stage: request.stage,
                    epoch: request.epoch,
                    shuffle: request.shuffle.clone(),
                });
                request.clone()
            }
            (Some(Row::Allocation(old)), Some(Row::Generation { shuffle, .. }))
                if shuffle == request.shuffle =>
            {
                let old = Registration {
                    owner: owner.clone(),
                    ..old
                };
                let Ok(renewed) = old.renewed(request) else {
                    return Ok(Err(Refusal::Conflict));
                };
                renewed
            }
            _ => return Ok(Err(Refusal::Conflict)),
        };
        if let Err(r) = self.reserve(&binding, writes)? {
            return Ok(Err(r));
        }
        writes.push(Row::Scope(owner.clone(), cleanup_expires_ms));
        writes.push(Row::Allocation(binding.clone()));
        Ok(Ok(Allocation {
            binding,
            cleanup_expires_ms,
        }))
    }

    fn prepare(
        &mut self,
        intent: &Intent,
        certificate: Digest,
        writes: &mut Vec<Row>,
    ) -> Plan<Option<Allocation>> {
        match &intent.action {
            Action::Proof(v) => {
                self.publish_proof(v, &intent.authority, certificate, intent.operation, writes)
            }
            Action::Bind(ns) => match self.row(Key::Namespace)? {
                Some(Row::Namespace(current)) if current == *ns => Ok(Ok(None)),
                Some(_) => Ok(Err(Refusal::Conflict)),
                None => {
                    writes.push(Row::Namespace(ns.clone()));
                    Ok(Ok(None))
                }
            },
            Action::Ledger(v) => {
                if !self.namespace(&intent.authority)? {
                    return Ok(Err(Refusal::Permission));
                }
                self.ledger(v, writes)
            }
            Action::Register(v) => {
                if !self.namespace(&intent.authority)? {
                    return Ok(Err(Refusal::Permission));
                }
                Ok(self.register(v, writes)?.map(Some))
            }
        }
    }
}

pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &ShuffleCommand,
    batch: &mut AtomicBatch,
    capacity: CommittedCapacity,
) -> io::Result<TypedResponse> {
    let reject = TypedResponse::ShuffleRejected;
    let Some(before) = previous else {
        return Ok(reject(Refusal::StaleRoute));
    };
    let intent = command.intent().map_err(err)?;
    let mut selected = Selection {
        view,
        g,
        before,
        at: command.observed_at,
        batch,
    };
    let principal = match &intent.action {
        Action::Proof(v) => Some(&v.proof.owner),
        _ => None,
    };
    match selected.authorize(
        &intent.authority,
        command.certificate,
        capacity.membership,
        principal,
    )? {
        Ok((v, _)) if v == command.activation_version => (),
        Ok(_) => return Ok(reject(Refusal::StaleRoute)),
        Err(r) => return Ok(reject(r)),
    }
    match selected.original(&intent.authority, &intent.operation, &command.intent_sha256)? {
        Ok(Some(v)) => return Ok(TypedResponse::Shuffle(v)),
        Ok(None) => (),
        Err(r) => return Ok(reject(r)),
    }
    let mut writes = Vec::new();
    let allocation = match selected.prepare(&intent, command.certificate, &mut writes)? {
        Ok(v) => v,
        Err(r) => return Ok(reject(r)),
    };
    let receipt = Box::new(Receipt {
        intent,
        allocation,
        applied_revision: applied.index,
    });
    writes.push(Row::Original(receipt.clone()));
    let mut rows = Vec::new();
    for row in writes {
        let key = row.key().encode(g).map_err(err)?;
        let raw = row.encode(applied.index).map_err(err)?;
        if key.len() > capacity.max_key_bytes
            || raw.len() > capacity.max_value_bytes
            || matches!(row, Row::Original(_)) && raw.len() > capacity.max_receipt_payload
        {
            return Ok(reject(Refusal::Capacity));
        }
        rows.push((key, raw));
    }
    let clock = state::clock_key(g, SHUFFLE_CUSTODY_SCOPE).map_err(err)?;
    use meta_protocol::shuffle::budget;
    let budget_key = budget::key(g).map_err(err)?;
    let Some(raw) = selected.capture(Family::State, &budget_key)? else {
        return Ok(reject(Refusal::StaleRoute));
    };
    let (revision, mut quota) = budget::ShuffleBudget::decode(&raw).map_err(err)?;
    prior(revision, before.index)?;
    for (key, bytes) in &rows {
        let old = view.read(Family::State, key).map_err(err)?;
        if let Some(raw) = old {
            quota.bytes = quota
                .bytes
                .checked_sub(raw.len() as u64)
                .ok_or_else(|| err("shuffle budget mismatch"))?;
        } else {
            quota.records = quota
                .records
                .checked_add(1)
                .ok_or_else(|| err("shuffle record overflow"))?;
            quota.bytes = quota
                .bytes
                .checked_add(key.len() as u64)
                .ok_or_else(|| err("shuffle key overflow"))?;
        }
        quota.bytes = quota
            .bytes
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| err("shuffle value overflow"))?;
    }
    if quota.records > quota.max_records || quota.bytes > quota.max_bytes {
        return Ok(reject(Refusal::Capacity));
    }
    batch
        .put(
            Family::State,
            &budget_key,
            &quota.encode(applied.index).map_err(err)?,
        )
        .map_err(err)?;
    for (key, raw) in rows {
        batch.put(Family::State, &key, &raw).map_err(err)?;
    }
    batch
        .put(
            Family::State,
            &clock,
            &state::encode_clock(command.observed_at, applied.index).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::Shuffle(receipt))
}

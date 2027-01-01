//! Restore the custody scope in the selected generation. The generic scan
//! already accounts for each materialized row, so add only unspent capacity.
use super::{err, ioerr, GenerationQuota};
use meta_protocol::{
    root::directory::{
        self, RouteState, ScopeRoute, EXECUTION_OWNER_SCOPE, SHUFFLE_CUSTODY_SCOPE as S,
    },
    shuffle::{
        budget::ShuffleBudget,
        record::{self, Key, Record, Row},
        registration::Action,
    },
    snapshot::SnapshotManifest,
};
use meta_storage::{Family, ReadView};
use std::io;

pub(super) struct Custody {
    route: ScopeRoute,
    budget: Option<ShuffleBudget>,
    namespace: Option<[u8; 32]>,
    records: u64,
    bytes: u64,
}

fn required(view: &ReadView<'_>, generation: u64, key: Key<'_>) -> io::Result<Row> {
    let k = key.encode(generation).map_err(ioerr)?;
    let raw = view
        .read(Family::State, &k)
        .map_err(ioerr)?
        .ok_or_else(|| err("shuffle reference missing in selected generation"))?;
    Ok(record::validate_relative_record(false, &k[9..], &raw)
        .map_err(ioerr)?
        .row)
}

impl Custody {
    pub(super) fn load(
        view: &ReadView<'_>,
        g: u64,
        m: &SnapshotManifest,
    ) -> io::Result<Option<Self>> {
        let lookup = |scope: &[u8]| -> io::Result<Option<ScopeRoute>> {
            view.read(
                Family::State,
                &directory::scope_key(g, scope).map_err(ioerr)?,
            )
            .map_err(ioerr)?
            .map(|v| ScopeRoute::decode(&v).map_err(ioerr))
            .transpose()
        };
        let Some(route) = lookup(S)? else {
            return Ok(None);
        };
        let execution = lookup(EXECUTION_OWNER_SCOPE)?
            .ok_or_else(|| err("shuffle missing execution directory"))?;
        let applied = m
            .last_applied
            .ok_or_else(|| err("shuffle missing applied"))?
            .index;
        if route.stable_scope_id != S
            || route.home_group_id != m.group_id
            || route.cluster_incarnation != m.cluster_incarnation
            || route.transfer_id.is_some()
            || !matches!(route.state, RouteState::Provisioning | RouteState::Active)
            || execution.stable_scope_id != EXECUTION_OWNER_SCOPE
            || execution.state != RouteState::Active
            || execution.home_group_id != route.home_group_id
            || execution.cluster_incarnation != route.cluster_incarnation
            || execution.transfer_id.is_some()
            || execution.directory_revision > applied
            || route.directory_revision > applied
        {
            return Err(err("shuffle and execution route placement mismatch"));
        }
        Ok(Some(Self {
            route,
            budget: None,
            namespace: None,
            records: 0,
            bytes: 0,
        }))
    }

    pub(super) fn observe(
        &mut self,
        view: &ReadView<'_>,
        g: u64,
        record: &Record,
        k: usize,
        v: usize,
    ) -> io::Result<()> {
        if record.revision < self.route.directory_revision {
            return Err(err("shuffle record predates custody route"));
        }
        if let Row::Budget(b) = &record.row {
            if self.budget.replace(*b).is_some() {
                return Err(err("duplicate shuffle budget"));
            }
            return Ok(());
        }
        if self.route.state != RouteState::Active
            || record.revision == self.route.directory_revision
        {
            return Err(err("shuffle writes precede scope activation"));
        }
        let size = k
            .checked_add(v)
            .ok_or_else(|| err("shuffle record size overflow"))?;
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| err("shuffle record count overflow"))?;
        self.bytes = self
            .bytes
            .checked_add(size as u64)
            .ok_or_else(|| err("shuffle bytes overflow"))?;
        let invalid = || err("shuffle allocation or metadata reference mismatch");
        match &record.row {
            Row::Budget(_) => return Err(invalid()),
            Row::Namespace(ns) => self.namespace = Some(ns.digest().map_err(ioerr)?),
            Row::Scope(owner, _) => {
                required(view, g, Key::Book(&owner.query))?;
            }
            Row::Allocation(a) => {
                let q = &a.owner.query;
                let Row::Scope(owner, expires) = required(view, g, Key::Scope(q))? else {
                    return Err(invalid());
                };
                let Row::Generation { shuffle, .. } =
                    required(view, g, Key::Generation(q, a.stage, a.epoch))?
                else {
                    return Err(invalid());
                };
                let Row::Book(book) = required(view, g, Key::Book(q))? else {
                    return Err(invalid());
                };
                if owner.query != a.owner.query
                    || owner.token < a.owner.token
                    || (owner.token == a.owner.token && owner != a.owner)
                    || expires < a.expires_ms
                    || shuffle != a.shuffle
                    || book.ids.binary_search(&a.shuffle).is_err()
                {
                    return Err(invalid());
                }
            }
            Row::Generation {
                query,
                stage,
                epoch,
                shuffle,
            } => {
                let Row::Allocation(a) = required(view, g, Key::Allocation(shuffle))? else {
                    return Err(invalid());
                };
                if a.owner.query != *query || a.stage != *stage || a.epoch != *epoch {
                    return Err(invalid());
                }
            }
            Row::Book(b) => {
                for id in &b.ids {
                    let Row::Allocation(a) = required(view, g, Key::Allocation(id))? else {
                        return Err(invalid());
                    };
                    if a.owner.query != b.query {
                        return Err(invalid());
                    }
                }
                if b.root != [0; 32] {
                    required(view, g, Key::Page(&b.query, b.root))?;
                }
            }
            Row::Page(page) => {
                required(view, g, Key::Book(&page.query))?;
                for digest in page.children().map_err(ioerr)? {
                    required(view, g, Key::Page(&page.query, digest))?;
                }
            }
            Row::Proof(p, operation) => {
                let Row::Original(receipt) = required(view, g, Key::Original(operation))? else {
                    return Err(invalid());
                };
                if receipt.applied_revision != record.revision
                    || !matches!(&receipt.intent.action, Action::Proof(change) if change.page.is_none() && &change.proof==p)
                {
                    return Err(invalid());
                }
                required(view, g, Key::ProofPage(&p.owner.query, p.root))?;
            }
            Row::ProofPage(page) => {
                for child in page.children().map_err(ioerr)? {
                    required(view, g, Key::ProofPage(&page.query, child))?;
                }
            }
            Row::Original(r) => {
                let auth = &r.intent.authority;
                let namespace = if let Action::Proof(v) = &r.intent.action {
                    use sha2::{Digest as _, Sha256};
                    let proof = &v.proof;
                    if proof.owner.id != auth.actor || proof.owner.incarnation != auth.process {
                        return Err(invalid());
                    }
                    required(view, g, Key::ProofPage(&proof.owner.query, proof.root))?;
                    if v.page.is_none() {
                        let Row::Proof(latest, operation) =
                            required(view, g, Key::Proof(&proof.owner.query))?
                        else {
                            return Err(invalid());
                        };
                        if proof.event != latest.event
                            || proof.admission != latest.admission
                            || proof.owner.token > latest.owner.token
                            || proof.recoverable != latest.recoverable
                            || (operation != r.intent.operation
                                && r.applied_revision > latest.expected)
                        {
                            return Err(invalid());
                        }
                    }
                    Some(<[u8; 32]>::from(Sha256::digest(
                        proof.owner.query.as_bytes(),
                    )))
                } else {
                    self.namespace
                };
                if Some(auth.namespace) != namespace
                    || auth.custody != self.route.binding().map_err(ioerr)?
                {
                    return Err(invalid());
                }
                if let Action::Register(a) = &r.intent.action {
                    required(view, g, Key::Allocation(&a.shuffle))?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn finish(self, q: &mut GenerationQuota) -> io::Result<()> {
        let b = self
            .budget
            .ok_or_else(|| err("shuffle scope without budget"))?;
        if (b.records, b.bytes) != (self.records, self.bytes)
            || (self.records > 0) != self.namespace.is_some()
        {
            return Err(err(
                "shuffle custody quota inconsistent with selected records",
            ));
        }
        q.future_records = q
            .future_records
            .checked_add(b.max_records - b.records)
            .ok_or_else(|| err("shuffle future record overflow"))?;
        q.future_bytes = q
            .future_bytes
            .checked_add(b.max_bytes - b.bytes)
            .ok_or_else(|| err("shuffle future byte overflow"))?;
        Ok(())
    }
}

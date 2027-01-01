// SPDX-License-Identifier: Apache-2.0
//! One exact foreground query claim. Dataset leases are not foreground grants.
use super::*;
use meta_protocol::command::InstantValue;
use meta_protocol::managed::iceberg::PaimonSchemaPurpose;
use meta_protocol::source::paimon::reader::{self, Cell, Pin, ReaderIntent};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>, intent: &ReaderIntent, route: &MetaScopeRoute, now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(owner) = selected.ddl_owner(&intent.owner, route, now)? else { return Ok(None); };
    if owner.anchor.query_tenant.as_deref() != Some(&intent.actor.tenant)
        || owner.anchor.coordinator_work.is_some()
        || selected.subject(intent.owner.execution_id.as_bytes())?.is_some()
    { return Ok(None); }
    let Some(admitted) = selected.admission(intent.owner.execution_id.as_bytes())? else { return Ok(None); };
    if admitted.owner != intent.actor || admitted.expires_at <= now
        || !journal::permits_ddl_statement(selected, &intent.owner, intent.acceptance, &admitted, now, provider)?
        || selected.acl(AclIdentity::AuthorizationRevision)? != Some(AclCell::AuthorizationRevision(intent.authorization_revision))
    { return Ok(None); }
    let expiry = owner.member_expires_at.min(owner.anchor.anchor.expires_at).min(admitted.expires_at);
    Ok((expiry > now && !selected.exhausted).then_some(SourceAuthorization { expires_at: Some(expiry) }))
}

// Both current exact table grant and committed native version are selected in the same state cut.
// The internal retained lookup has already verified UUID, incarnation, schema, source membership and pointer.
fn observed(selected: &mut Selected<'_, '_>, intent: &ReaderIntent) -> io::Result<Option<Pin>> {
    let t = &intent.table;
    let Some(row) = crate::source::table::declaration::current_parent(selected, &t.tenant, &intent.actor.principal,
        &t.catalog, &intent.incarnation, intent.catalog_revision, &t.schema, &t.table, PaimonSchemaPurpose::Dataset(intent.snapshot))?
    else { return Ok(None); };
    let Some(head) = row.publication else { return Ok(None); };
    if !row.raw_read || row.declaration.uuid != intent.uuid || head.snapshot != intent.snapshot
        || row.authorization_revision != intent.authorization_revision || selected.exhausted { return Ok(None); }
    Ok(Some(Pin { intent: intent.clone(), head_revision: head.applied, reference: head.reference,
        request_sha256: head.request_sha256, membership_sha256: head.membership,
        declaration_sha256: row.declaration_sha256, schema_sha256: row.schema_sha256 }))
}

fn cell(value: Cell) -> SourceCell { SourceCell::PaimonReader(Box::new(value)) }

pub(in crate::source) fn current(selected: &mut Selected<'_, '_>, intent: &ReaderIntent) -> io::Result<Option<(u64, Pin)>> {
    let g = selected.generation;
    let Some((at, SourceCell::PaimonReader(v))) = selected.table_cell::<SourceCell>(intent.key(g).map_err(err)?)?
    else { return Ok(None); };
    let Cell::Owner(pin) = *v else { return Err(err("Paimon reader owner key changed kind")); };
    if pin.intent != *intent || observed(selected, intent)?.as_ref() != Some(&pin) { return Ok(None); }
    let reverse = cell(Cell::Version(pin.clone()));
    if selected.table_cell::<SourceCell>(reverse.key(g).map_err(err)?)? != Some((at, reverse)) || selected.exhausted {
        return Ok(None);
    }
    Ok(Some((at, pin)))
}

impl Transition<'_> {
    pub(super) fn paimon_reader(&mut self, selected: &mut Selected<'_, '_>, intent: &ReaderIntent) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?.is_none() { return Err(PlanError::Denied); }
        if let Some(replay) = self.admit_ddl(selected)? {
            if current(selected, intent)?.is_none() { return Err(PlanError::Denied); }
            return Ok(replay);
        }
        let g = selected.generation;
        let prefix = reader::owner_prefix(g, &intent.owner.execution_id).map_err(err)?;
        let mut count = 0usize;
        let complete = selected.table_range::<SourceCell>(&prefix, reader::MAX_PER_EXECUTION, |_, batch| {
            count += batch.rows.len();
            Ok(())
        })?;
        if !complete || selected.exhausted || count >= reader::MAX_PER_EXECUTION {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let pin = observed(selected, intent)?.ok_or(PlanError::Denied)?;
        let pin_sha256 = pin.digest().map_err(err)?;
        let revision = self.applied.index;
        let mut changes = Vec::with_capacity(2);
        for entry in [cell(Cell::Owner(pin.clone())), cell(Cell::Version(pin))] {
            let key = entry.key(g).map_err(err)?;
            if selected.source(key.clone())?.is_some() { return Err(super::refresh::conflict()); }
            changes.push(Change::Put(key, entry.encode(revision).map_err(err)?));
        }
        if selected.exhausted { return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity)); }
        Ok(Mutation { changes, entered_now: false,
            receipt: SourceAuthorityReceipt { operation_id: cmd.operation_id.clone(), intent_sha256: cmd.intent_sha256,
                applied_revision: revision, absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::PaimonReader((intent.digest().map_err(err)?, pin_sha256)) } })
    }
}

/// Return the exact two-row preimages for the common terminal-retirement CAS, never on clock expiry alone.
pub(super) fn retire(
    view: &ReadView<'_>, generation: u64, applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
) -> io::Result<(Vec<(Vec<u8>, Vec<u8>)>, Vec<ReaderIntent>)> {
    use meta_storage::{ScanStart, StateFamily};
    let prefix = reader::owner_prefix(generation, &original.execution_id).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view.state_cursor(StateFamily::State, ScanStart::Inclusive(&prefix), Some(&end)).map_err(err)?;
    let mut rows = Vec::new();
    let mut intents = Vec::new();
    loop {
        let page = cursor.next_page(super::super::SOURCE_PAGE_RECORDS, super::super::SOURCE_PAGE_BYTES).map_err(err)?;
        if page.records.is_empty() && page.has_more { return Err(err("Paimon reader retirement stalled")); }
        for record in page.records {
            let (at, SourceCell::PaimonReader(v)) = SourceCell::decode(&record.value).map_err(err)? else {
                return Err(err("Paimon reader retirement owner key changed kind"));
            };
            let Cell::Owner(pin) = *v else { return Err(err("unexpected Paimon reverse index")); };
            let owner = &pin.intent.owner;
            if at > applied.index || pin.intent.key(generation).map_err(err)? != record.key
                || owner.execution_id != original.execution_id || owner.owner_id != original.owner_id
                || owner.owner_incarnation != original.owner_incarnation || owner.fence != original.fencing_token {
                return Err(err("Paimon reader retirement is not the original execution"));
            }
            let intent = pin.intent.clone();
            let reverse = cell(Cell::Version(pin));
            let key = reverse.key(generation).map_err(err)?;
            let bytes = view.read(Family::State, &key).map_err(err)?.ok_or_else(|| err("Paimon reader lost its reverse index"))?;
            if SourceCell::decode(&bytes).map_err(err)? != (at, reverse) { return Err(err("Paimon reader changed its held version")); }
            rows.push((record.key, record.value));
            rows.push((key, bytes));
            intents.push(intent);
            if intents.len() > reader::MAX_PER_EXECUTION { return Err(err("Paimon query reader capacity exceeded")); }
        }
        if !page.has_more { break; }
    }
    Ok((rows, intents))
}

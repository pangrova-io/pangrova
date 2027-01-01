//! Original SQL-elected native source, not an ordinary SDK manifest or authority to read objects.
use super::*;
use meta_protocol::source::publication::{NativeWriteFinalization, WriteState};
pub(in crate::source) fn select(
    s: &mut Selected<'_, '_>,
    head: &published::SourceHead,
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<lance::PositiveBlobHead>> {
    select_version(s, head, now, true)
}

/// Immutable membership ancestry/audit. This never authorizes a new pin, an SDK read, or an object deletion.
pub(in crate::source) fn original_membership(
    s: &mut Selected<'_, '_>, head: &published::SourceHead, now: meta_protocol::command::InstantValue,
) -> io::Result<Option<lance::PositiveBlobHead>> {
    select_version(s, head, now, false)
}

fn select_version(s: &mut Selected<'_, '_>, head: &published::SourceHead, now: meta_protocol::command::InstantValue,
    require_readable: bool) -> io::Result<Option<lance::PositiveBlobHead>> {
    let g = s.generation;
    let Some(root) = &head.accepted else {
        return Ok(None);
    };
    if head.ordinary.is_some()
        || root.version == 0
        || root.version != head.version
        || root.rows != head.rows
        || root.schema_sha256 != head.schema_sha256
    {
        return Ok(None);
    }
    let id = head.source.table_uuid().map_err(err)?;
    let Some((revision, SourceCell::BlobRetentionOrigin(origin))) = s.table_cell::<SourceCell>(
        lance::retention::Origin::key_for(g, id, root.version).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if origin.accepted_revision != revision
        || origin.accepted_at > now
        || origin.table != id
        || origin.version != head.version
        || origin.fingerprint != root.membership_id
        || origin.root != root.commitment(&head.source).map_err(err)?
    {
        return Ok(None);
    }
    let fp = &origin.fingerprint;
    let Some(SourceCell::Reservation(r)) =
        s.source(published::original_reservation_key(g, fp).map_err(err)?)?
    else {
        return Ok(None);
    };
    if require_readable {
        // The admission, APPEND parent and Dataset/SQL reader all select the same original LIVE receipt.
        // A historical commit alone must not grant a new reader after retirement has begun.
        let Some((at,SourceCell::BlobRetentionLive(live)))=s.table_cell::<SourceCell>(
            lance::retention::Live::key_for(g,id,root.version).map_err(err)?)? else{return Ok(None)};
        if at!=revision||!live.matches(&origin,&r).map_err(err)? {return Ok(None)}
    }
    let Some(SourceCell::Journal(j)) =
        s.source(published::original_journal_key(g, &r.execution_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::ObservedStage(stage)) =
        s.source(published::original_stage_seal_key(g, fp).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(sql) = journal::write::committed_proof(s, &r.execution_id)? else {
        return Ok(None);
    };
    if sql.committed_at.index != revision
        || sql.source_kind != 22
        || sql.commit_fingerprint != *fp
        || sql.table_uuid != id
        || sql.expected_head_revision != r.base_head_revision
        || sql.committed_head_revision != head.head_revision
        || sql.publication_sha256 != Some(root.manifest.content_sha256)
        || r.source != head.source
        || r.candidate != *root
        || r.state != WriteState::Accepted
        || r.fingerprint != *fp
        || r.base_version.checked_add(1) != Some(head.version)
        || r.base_head_revision.checked_add(1) != Some(head.head_revision)
        || j.state != WriteState::Accepted
        || j.fingerprint != *fp
        || j.execution_id != r.execution_id
        || j.source != r.source
        || j.finalization
            != Some(NativeWriteFinalization {
                published_version: root.version,
                manifest_sha256: root.manifest.content_sha256,
            })
        || stage.candidate != *root
        || stage.source != head.source
        || stage.execution_id != r.execution_id
        || stage.commitment().map_err(err)? != r.seal_receipt_sha256
        || stage.producer_worker_id == stage.observer_worker_id
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(lance::PositiveBlobHead {
        selected_frame: None,
        execution: r.execution_id,
        origin,
    }))
}

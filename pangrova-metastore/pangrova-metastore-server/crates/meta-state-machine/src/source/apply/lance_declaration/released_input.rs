// SPDX-License-Identifier: Apache-2.0
//! Historical positive acquisition and the same original execution's confirmed drain.
//! Current absence alone, expiry and an unrelated terminal owner are not releases.
use super::*;
use meta_protocol::source::lance::reader;

pub(super) fn verify(s:&mut Selected<'_, '_>,h:&published::SourceHead,origin:&lance::retention::Origin,
    declaration:&Declaration,required:&lance::ReleasedMediaInput,child_commit:u64,principal:&str,target:&MetaScopeRoute,
    now:InstantValue)->io::Result<Option<[u64;3]>> {
    let Some(root)=h.accepted.as_ref() else {return Ok(None);};
    let src=&h.source;
    let Some((owner,acceptance,retired,terminal))=journal::retired_foreground_reader_owner(s,&required.execution,
        principal,&src.table.tenant,now)? else {return Ok(None);};
    if retired<=child_commit || h.version!=required.parent || root.membership_id!=origin.fingerprint
        || root.commitment(src).map_err(err)?!=origin.root || declaration.source!=*src {return Ok(None);}
    let intent=reader::Intent{owner,acceptance,
        actor:meta_protocol::source::session::SqlOwner{principal:principal.to_owned(),tenant:src.table.tenant.clone()},
        authorization_revision:required.acquisition_acl,table:src.table.clone(),incarnation:src.deployment_incarnation.clone(),
        catalog_revision:src.deployment_revision,uuid:src.table_uuid().map_err(err)?,version:h.version,field:root.blob_field_id,purpose:2};
    let operation=intent.operation_id().map_err(err)?;
    let Some(receipt)=read::retained_lance_reader_receipt(s,target,&operation)? else {return Ok(None);};
    let pin=reader::Pin{intent:intent.clone(),fingerprint:origin.fingerprint,root:origin.root,manifest:root.manifest.content_sha256,
        declaration:declaration.declaration_sha256,schema:declaration.schema_sha256,accepted_at:origin.accepted_revision};
    let wire=published::SourceIntent::LanceBlobReader(Box::new(intent.clone()));
    if receipt.operation_id!=operation || receipt.intent_sha256!=published::SourceAuthorityCommand::intent_digest(
        &target.scope_id,&operation,receipt.absolute_deadline,&wire).map_err(err)?
        || receipt.outcome!=published::SourceOutcome::LanceBlobReader((intent.digest().map_err(err)?,pin.digest().map_err(err)?))
        || receipt.applied_revision<=origin.accepted_revision || receipt.applied_revision>=child_commit
    {return Ok(None);}
    for cell in [reader::Cell::Owner(pin.clone()),reader::Cell::Version(pin)] {
        if s.source(cell.key(s.generation).map_err(err)?)?.is_some() || s.exhausted {return Ok(None);}
    }
    Ok(Some([receipt.applied_revision,retired,terminal]))
}

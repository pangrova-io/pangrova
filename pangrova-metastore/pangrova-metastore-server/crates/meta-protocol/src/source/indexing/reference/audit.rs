// SPDX-License-Identifier: Apache-2.0
//! Original attached metadata and the independently selected current native metadata. Not proof of current tag presence.
use super::*;
use crate::managed::iceberg::ManagedIcebergTable;
pub fn locator(
    a: &pointer::Anchor,
    v: &Transfer,
    t: &ManagedIcebergTable,
    current: &ImmutableObjectRef,
) -> Result<Vec<u8>> {
    a.validate()?;
    v.validate()?;
    current.validate(MAX)?;
    require_hash(&current.content_sha256)?;
    let d = &v.draft;
    // A newer (otherwise valid) ref under the same bucket must still denote
    // the literal versioned object named by the currently selected catalog row.
    let authority = d
        .root
        .split_once("://")
        .and_then(|(scheme, rest)| {
            rest.split_once('/')
                .map(|(bucket, _)| format!("{scheme}://{bucket}/"))
        })
        .ok_or(CodecError::NonCanonical)?;
    let Some((_, original)) = v.acknowledged.as_ref() else {
        return Err(CodecError::Inconsistent);
    };
    let Some((verified, w)) = &v.verification else {
        return Err(CodecError::Inconsistent);
    };
    let Some(tagged) = v.published else {
        return Err(CodecError::Inconsistent);
    };
    if !d.attach
        || a.committed_at <= *verified
        || !w.matches(v)?
        || !a.commit.matches(v)?
        || tagged != a.commit.before + 1
        || t.tenant != a.baseline.tenant
        || t.catalog != a.baseline.catalog
        || t.catalog_incarnation != a.baseline.catalog_incarnation
        || t.catalog_revision != a.baseline.catalog_revision
        || t.namespace != a.baseline.namespace
        || t.table != a.baseline.table
        || t.table_uuid != d.table_uuid
        || t.location != d.root
        || t.head_revision < tagged
        || current.scope_sha256 != original.scope_sha256
        || current.provider != original.provider
        || t.metadata_location.strip_prefix(&authority) != Some(current.object_key.as_str())
        || t.metadata_location
            .strip_prefix(&(d.root.clone() + "/metadata/"))
            .is_none_or(|name| name.is_empty() || name.contains('/'))
        || t.head_revision == tagged && (t.metadata_location != d.target_uri || current != original)
    {
        return Err(CodecError::Inconsistent);
    }
    let mut out = vec![1];
    v.id.append(&mut out)?;
    field(&mut out, &v.owner.attempt, 512)?;
    out.extend(d.table_uuid);
    field(&mut out, &d.root, 4096)?;
    for n in [
        d.snapshot,
        d.authorization_revision,
        d.catalog_revision,
        a.committed_at,
        tagged,
        t.head_revision,
    ] {
        out.extend(n.to_be_bytes());
    }
    out.extend(w.original);
    field(&mut out, &d.target_uri, 8192)?;
    original.append(&mut out, MAX)?;
    field(&mut out, &t.metadata_location, 8192)?;
    current.append(&mut out, MAX)?;
    Ok(out)
}

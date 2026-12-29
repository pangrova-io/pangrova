// SPDX-License-Identifier: Apache-2.0
//! The original event receipt identifies the stream. Read the current manifest from the table.
use super::*;
use meta_protocol::source::acl::TableIdentity;

pub(super) fn current(
    selected: &mut Selected<'_, '_>,
    target: &TableIdentity,
    principal: &str,
    table_uuid: [u8; 16],
) -> io::Result<Option<(u64, u64, [u8; 32])>> {
    let g = selected.generation;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &target.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if catalog.provider != "lance" || catalog.name != target.catalog {
        return Ok(None);
    }
    let Some((uuid, root)) =
        table::identity::resolve(selected, target, &catalog.incarnation, principal)?
    else {
        return Ok(None);
    };
    if uuid != table_uuid || root.catalog_revision != catalog.revision {
        return Ok(None);
    }
    let Some(source) = root.lance else {
        return Ok(None);
    };
    let key = published::source_head_key(g, &source).map_err(err)?;
    let Some(SourceCell::EventHead(head)) = selected.source(key)? else {
        return Ok(None);
    };
    if selected.exhausted || *source != head.source {
        return Ok(None);
    }
    Ok(Some((
        head.version(),
        head.rows,
        head.manifest.content_sha256,
    )))
}

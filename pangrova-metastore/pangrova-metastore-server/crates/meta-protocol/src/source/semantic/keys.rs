//! The version range is directly ordered for SHOW: view name ascending, then newest first.
use super::{identifier, positive, SemanticViewId, DIGEST, PUBLICATION, VERSION};
use crate::{
    command::framed, index::Hash, root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::session::require_hash, state::generation_prefix, storage::CodecError,
};

fn prefix(
    generation: u64,
    kind: u8,
    tenant: &str,
    catalog: &str,
    schema: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([63, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut key, &[kind])?;
    for field in [tenant, catalog, schema] {
        identifier(field)?;
        framed(&mut key, field.as_bytes())?;
    }
    Ok(key)
}

fn view_key(generation: u64, kind: u8, id: &SemanticViewId) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(generation, kind, &id.tenant, &id.catalog, &id.schema)?;
    // NUL is forbidden in identifiers. A length prefix here would order names by length.
    identifier(&id.view)?;
    key.extend(id.view.as_bytes());
    key.push(0);
    Ok(key)
}

pub fn semantic_schema_prefix(
    generation: u64,
    tenant: &str,
    catalog: &str,
    schema: &str,
) -> Result<Vec<u8>, CodecError> {
    prefix(generation, VERSION, tenant, catalog, schema)
}

pub fn semantic_version_prefix(
    generation: u64,
    id: &SemanticViewId,
) -> Result<Vec<u8>, CodecError> {
    view_key(generation, VERSION, id)
}

pub fn semantic_version_key(
    generation: u64,
    id: &SemanticViewId,
    version: u64,
) -> Result<Vec<u8>, CodecError> {
    positive(version)?;
    let mut key = semantic_version_prefix(generation, id)?;
    key.extend((!version).to_be_bytes());
    Ok(key)
}

pub fn semantic_digest_key(
    generation: u64,
    id: &SemanticViewId,
    digest: &Hash,
) -> Result<Vec<u8>, CodecError> {
    require_hash(digest)?;
    let mut key = view_key(generation, DIGEST, id)?;
    key.extend(digest);
    Ok(key)
}

/// A pending declaration belongs to one accepted query. An abandoned upload cannot
/// take a permanent lock on a view name or on its digest.
pub fn semantic_transfer_key(generation: u64, query: &str) -> Result<Vec<u8>, CodecError> {
    crate::command::opaque(query.as_bytes())?;
    let mut key = generation_prefix(generation)?;
    key.extend([63, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    framed(&mut key, &[super::TRANSFER])?;
    framed(&mut key, query.as_bytes())?;
    Ok(key)
}

pub fn semantic_publication_key(
    generation: u64,
    id: &SemanticViewId,
) -> Result<Vec<u8>, CodecError> {
    view_key(generation, PUBLICATION, id)
}

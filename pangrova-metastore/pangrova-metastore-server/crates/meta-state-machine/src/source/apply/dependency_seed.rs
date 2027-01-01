// SPDX-License-Identifier: Apache-2.0
//! A private writer's logical input comes exclusively from its own durable
//! DependencyWrite reader pin, not another query's current output generation.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::materialization::{
        MaterializationCell as Cell, ReaderGeneration, ReaderRow, ReaderSelection, Seed, reader_key,
    },
};

pub(super) fn selected(
    selected: &mut Selected<'_, '_>,
    seed: &Seed,
    now: InstantValue,
) -> io::Result<Option<(u64, ReaderRow, ReaderGeneration)>> {
    let Some(binding) = &seed.dependency else {
        return Ok(None);
    };
    let req = &seed.request;
    let [source] = req.identity.sources.as_slice() else {
        return Ok(None);
    };
    let Some(source) = source.logical() else {
        return Ok(None);
    };
    let Some((_, Cell::Reader(original))) = selected.table_cell::<Cell>(
        reader_key(selected.generation, &req.owner.execution_id, &source.name).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let intent = &original.intent;
    let Some(dependency) = &intent.dependency else {
        return Ok(None);
    };
    if intent.owner != req.owner
        || intent.acceptance != req.acceptance
        || intent.subject != req.identity.subject
        || intent.authorization_revision != req.revision
        || intent.digest().map_err(err)? != binding.reader_intent_sha256
        || dependency.original_subject_sha256 != binding.original_subject_sha256
        || dependency.downstream.name != req.identity.name
        || dependency.downstream.catalog_incarnation != req.identity.catalog_incarnation
        || dependency.downstream.incarnation != req.identity.incarnation
        || dependency.definition_sha256 != seed.definition_sha256
        || dependency.epoch != req.epoch
    {
        return Ok(None);
    }
    let Some((at, row)) = super::materialization_reader::current(selected, intent, now)? else {
        return Ok(None);
    };
    let ReaderSelection::Pinned(generation) = &row.selection else {
        return Ok(None);
    };
    if generation.incarnation != source.incarnation
        || generation.catalog_incarnation != source.catalog_incarnation
        || seed.source_heads.as_slice() != [generation.generation_revision]
        || selected.exhausted
    {
        return Ok(None);
    }
    let generation = generation.as_ref().clone();
    Ok(Some((at, row, generation)))
}

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    seed: &Seed,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    let Some((_, row, _)) = self::selected(selected, seed, now)? else {
        return Ok(None);
    };
    let original = selected.original_publication_revision(&row.intent.owner)?;
    let Some(auth) = super::materialization_reader::authorize(
        selected,
        &row.intent,
        original,
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    Ok(auth.expires_at.map(|v| v.min(row.valid_through)))
}

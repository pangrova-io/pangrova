// SPDX-License-Identifier: Apache-2.0
//! The first name owner, birth tombstone, state and indexes are one conditional write.
use super::*;
use meta_protocol::source::file::identity::{birth_key, Identity};

fn row(i: Identity) -> SourceCell {
    SourceCell::FileIdentity(Box::new(i))
}

pub(super) fn assign(
    selected: &mut Selected<'_, '_>,
    index: FileSpaceNameIndex,
    create: bool,
) -> io::Result<Vec<SourceCell>> {
    let g = selected.generation;
    let mut cells = Vec::new();
    if create {
        if selected
            .source(birth_key(g, &index.file_space_id).map_err(err)?)?
            .is_some()
        {
            return Err(err("file identity already issued"));
        }
        cells.push(row(Identity::Birth(index.clone(), false)));
    }
    let first = Identity::First(index.clone());
    match selected.source(first.key(g).map_err(err)?)? {
        None => cells.push(row(first)),
        Some(SourceCell::FileIdentity(old)) if *old == first => {}
        Some(SourceCell::FileIdentity(old)) if matches!(*old, Identity::First(_)) => {
            let later = Identity::Subsequent(index.clone());
            match selected.source(later.key(g).map_err(err)?)? {
                None => cells.push(row(later)),
                Some(SourceCell::FileIdentity(old)) if *old == later => {}
                _ => return Err(err("invalid file assignment")),
            }
        }
        _ => return Err(err("invalid initial file assignment")),
    }
    cells.push(SourceCell::FileSpaceName(Box::new(index)));
    Ok(cells)
}

pub(super) fn live(
    selected: &mut Selected<'_, '_>,
    current: &FileSpaceState,
) -> io::Result<FileSpaceNameIndex> {
    let key = birth_key(selected.generation, &current.id).map_err(err)?;
    let Some(SourceCell::FileIdentity(v)) = selected.source(key)? else {
        return Err(err("missing file birth"));
    };
    let Identity::Birth(birth, false) = *v else {
        return Err(err("file identity retired"));
    };
    if birth.file_space_id != current.id
        || birth.space_type != current.space_type
        || birth.catalog != current.catalog
        || birth.schema != current.schema
    {
        return Err(err("file identity namespace changed"));
    }
    Ok(birth)
}
pub(super) fn retire(
    selected: &mut Selected<'_, '_>,
    current: &FileSpaceState,
) -> io::Result<SourceCell> {
    Ok(row(Identity::Birth(live(selected, current)?, true)))
}

#[cfg(test)]
mod tests;

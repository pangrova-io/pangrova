// SPDX-License-Identifier: Apache-2.0
//! Live and retired IDs both remain verifiable. A grant or a current name
//! cannot point at a replacement that never held the recorded name.
use super::*;
use meta_protocol::source::file::{
    file_space_key,
    identity::{self, Identity},
    FileSpaceNameIndex,
};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_file_assignment(
        &mut self,
        i: &FileSpaceNameIndex,
        at: u64,
    ) -> io::Result<()> {
        let key = identity::first_key(
            self.generation,
            i.space_type,
            &i.catalog,
            &i.schema,
            &i.name,
        )
        .map_err(err)?;
        let first = self
            .optional_record(key)?
            .ok_or_else(|| err("missing initial file assignment"))?;
        let SourceRelativeValue::Source(SourceCell::FileIdentity(row)) = first.value else {
            return Err(err("wrong initial file assignment"));
        };
        let Identity::First(initial) = *row else {
            return Err(err("invalid initial file assignment"));
        };
        if first.revision > at {
            return Err(err("future initial file assignment"));
        }
        if &initial != i {
            let later = Identity::Subsequent(i.clone());
            let key = later.key(self.generation).map_err(err)?;
            let record = self
                .optional_record(key)?
                .ok_or_else(|| err("orphan file grant or binding"))?;
            if record.revision <= first.revision
                || record.revision > at
                || !matches!(record.value,SourceRelativeValue::Source(SourceCell::FileIdentity(actual)) if *actual==later)
            {
                return Err(err("invalid later file assignment"));
            }
        }
        Ok(())
    }

    pub(super) fn check_file_identity(&mut self, row: &Identity, revision: u64) -> io::Result<()> {
        let i = row.index();
        self.check_file_assignment(i, revision)?;
        let key = identity::birth_key(self.generation, &i.file_space_id).map_err(err)?;
        let SourceCell::FileIdentity(owner) = self.source(key)? else {
            return Err(err("missing file identity"));
        };
        let Identity::Birth(original, retired) = *owner else {
            return Err(err("wrong file identity"));
        };
        if original.space_type != i.space_type
            || original.catalog != i.catalog
            || original.schema != i.schema
        {
            return Err(err("file assignment escaped namespace"));
        }
        if let Identity::Subsequent(_) = row {
            let first = Identity::First(i.clone());
            if self.source(first.key(self.generation).map_err(err)?)?
                == SourceCell::FileIdentity(Box::new(first))
            {
                return Err(err("duplicate file assignment"));
            }
        }
        let key = file_space_key(self.generation, &i.file_space_id).map_err(err)?;
        match self.optional_related(key)? {
            None if retired => Ok(()),
            Some(SourceRelativeValue::Source(SourceCell::FileSpace(state)))
                if !retired
                    && state.space_type == i.space_type
                    && state.catalog == i.catalog
                    && state.schema == i.schema =>
            {
                Ok(())
            }
            _ => Err(err("file identity and live state differ")),
        }
    }
}

use meta_protocol::source::file::{
    import::directory::{key as directory_key, Cell, MAX_ENTRIES},
    FileSpaceType,
};
impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_file_directory(&mut self, v: &Cell) -> io::Result<()> {
        match v {
            Cell::Head(h) => {
                let stage = self.source(file_space_key(self.generation, &h.stage).map_err(err)?)?;
                if !matches!(stage,SourceCell::FileSpace(v) if v.space_type==FileSpaceType::Stage && v.directory_enabled)
                {
                    return Err(err("orphan directory"));
                }
                let ready = h.ready.as_ref().map(|v| (v.generation, v.pages));
                let scan = h.scan.as_ref().map(|v| (v.attempt, v.pages));
                for (pending, entries) in [(true, scan), (false, ready)] {
                    let Some((generation, count)) = entries else {
                        continue;
                    };
                    let mut last = None;
                    let mut seen = 0;
                    for i in 0..count {
                        let page = self.source(
                            directory_key(self.generation, &h.stage, Some((pending, i)))
                                .map_err(err)?,
                        )?;
                        let SourceCell::FileDirectory(p) = page else {
                            return Err(err("missing directory segment"));
                        };
                        let Cell::Page(p) = *p else {
                            return Err(err("directory page changed kind"));
                        };
                        if p.generation != generation
                            || last.is_some_and(|prev: String| prev >= p.entries[0].path)
                        {
                            return Err(err("mixed directory segments"));
                        }
                        seen += p.entries.len();
                        if seen > MAX_ENTRIES {
                            return Err(err("oversized directory"));
                        }
                        last = p.entries.last().map(|x| x.path.clone());
                    }
                }
            }
            Cell::Page(p) => {
                let head =
                    self.source(directory_key(self.generation, &p.stage, None).map_err(err)?)?;
                let SourceCell::FileDirectory(v) = head else {
                    return Err(err("unbound directory page"));
                };
                let Cell::Head(h) = *v else {
                    return Err(err("invalid directory owner"));
                };
                let bound = if p.pending {
                    h.scan
                        .is_some_and(|s| s.attempt == p.generation && p.ordinal < s.pages)
                } else {
                    h.ready
                        .is_some_and(|s| s.generation == p.generation && p.ordinal < s.pages)
                };
                if !bound {
                    return Err(err("foreign directory page"));
                }
            }
        }
        Ok(())
    }
}

// SPDX-License-Identifier: Apache-2.0
//! One selected state cut for exact Semantic View point reads. Every positive and absent
//! preimage participates in Selected::compare. As for other selectors, exhaustion is not
//! evidence of absence: the caller must reject an exhausted selection before admission.
use crate::source::{err, prior, Selected};
use meta_protocol::{
    index::Hash,
    source::semantic::{
        semantic_digest_key, semantic_publication_key, semantic_version_key, SemanticCell,
        SemanticDigestIndex, SemanticPublication, SemanticVersion, SemanticViewId,
    },
};
use std::io;

#[cfg(test)]
mod tests;

impl Selected<'_, '_> {
    fn semantic_row(&mut self, key: Vec<u8>) -> io::Result<Option<(u64, SemanticCell)>> {
        if self.exhausted {
            return Ok(None);
        }
        let Some(raw) = self.get(key.clone())? else {
            return Ok(None);
        };
        let (revision, cell) = SemanticCell::decode(&raw).map_err(err)?;
        prior(revision, self.previous)?;
        if cell.key(self.generation).map_err(err)? != key {
            return Err(err("selected Semantic View key/body mismatch"));
        }
        if let SemanticCell::Version(version) = &cell {
            version.require_at(self.applied).map_err(err)?;
        }
        Ok(Some((revision, cell)))
    }

    fn semantic_version_record(
        &mut self,
        id: &SemanticViewId,
        version: u64,
    ) -> io::Result<Option<(u64, Box<SemanticVersion>)>> {
        let key = semantic_version_key(self.generation, id, version).map_err(err)?;
        self.semantic_version_at_key(key)
    }

    pub(in crate::source) fn semantic_version_at_key(
        &mut self,
        key: Vec<u8>,
    ) -> io::Result<Option<(u64, Box<SemanticVersion>)>> {
        let Some((revision, cell)) = self.semantic_row(key)? else {
            return Ok(None);
        };
        let SemanticCell::Version(value) = cell else {
            return Err(err("expected Semantic View version"));
        };
        if self
            .semantic_digest(
                &value.id,
                &value.definition_sha256,
                Some((revision, &value)),
            )?
            .is_none()
        {
            if self.exhausted {
                return Ok(None);
            }
            return Err(err("Semantic View version lost its atomic digest index"));
        }
        Ok(Some((revision, value)))
    }

    pub(in crate::source) fn semantic_version(
        &mut self,
        id: &SemanticViewId,
        version: u64,
    ) -> io::Result<Option<Box<SemanticVersion>>> {
        Ok(self.semantic_version_record(id, version)?.map(|(_, v)| v))
    }

    pub(in crate::source) fn semantic_digest(
        &mut self,
        id: &SemanticViewId,
        hash: &Hash,
        selected: Option<(u64, &SemanticVersion)>,
    ) -> io::Result<Option<SemanticDigestIndex>> {
        let key = semantic_digest_key(self.generation, id, hash).map_err(err)?;
        let Some((revision, cell)) = self.semantic_row(key)? else {
            return Ok(None);
        };
        let SemanticCell::Digest(index) = cell else {
            return Err(err("expected Semantic View digest"));
        };
        // A forward lookup already selected this exact validated version at this cut.
        // A CREATE uniqueness lookup starts at the digest and must also read its version.
        if let Some((at, value)) = selected {
            if at != revision {
                return Err(err(
                    "Semantic View digest and version were not written atomically",
                ));
            }
            index.require_version(value).map_err(err)?;
            return Ok(Some(index));
        }
        let version = semantic_version_key(self.generation, id, index.version).map_err(err)?;
        match self.semantic_row(version)? {
            Some((at, SemanticCell::Version(value))) if at == revision => {
                index.require_version(&value).map_err(err)?
            }
            None if self.exhausted => return Ok(None),
            _ => return Err(err("Semantic View digest lost its atomic version")),
        }
        Ok(Some(index))
    }

    pub(in crate::source) fn semantic_publication(
        &mut self,
        id: &SemanticViewId,
    ) -> io::Result<Option<SemanticPublication>> {
        Ok(self.semantic_publication_record(id)?.map(|(head, _)| head))
    }

    pub(in crate::source) fn semantic_publication_record(
        &mut self,
        id: &SemanticViewId,
    ) -> io::Result<Option<(SemanticPublication, Box<SemanticVersion>)>> {
        let key = semantic_publication_key(self.generation, id).map_err(err)?;
        let Some((revision, cell)) = self.semantic_row(key)? else {
            return Ok(None);
        };
        let SemanticCell::Publication(head) = cell else {
            return Err(err("expected Semantic View publication"));
        };
        match self.semantic_version_record(id, head.active_version)? {
            Some((at, value)) if at < revision && head.epoch < revision => {
                head.require_version(&value).map_err(err)?;
                Ok(Some((head, value)))
            }
            None if self.exhausted => Ok(None),
            _ => Err(err(
                "Semantic View publication lacks a prior validated version",
            )),
        }
    }
}

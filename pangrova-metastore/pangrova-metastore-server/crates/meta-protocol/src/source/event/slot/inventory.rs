// SPDX-License-Identifier: Apache-2.0
//! Rebuild one task's original private write inventory from only its sealed
//! prefix. A different target, object alias or intersecting range is a conflict.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub struct Inventory {
    original: Option<Hash>,
    charged: u64,
    contents: BTreeSet<Hash>,
    intervals: BTreeMap<([u8; 16], i64), i64>,
}

impl Inventory {
    pub const LIMIT: usize = 512;
    pub fn include(&mut self, issue: &Issue) -> Result<(), CodecError> {
        let (_, fragment) = issue.originals()?;
        let mut p = issue.fingerprint().to_vec();
        for value in [
            &issue.tenant,
            &issue.principal,
            &issue.stream,
            &issue.table_id,
            &issue.store,
            &fragment.allocation_id,
            &fragment.source_provider,
            &fragment.source_incarnation,
        ] {
            encode(&mut p, value)?;
        }
        p.extend(issue.checkpoint);
        p.extend(issue.epoch.to_be_bytes());
        p.extend(issue.term.to_be_bytes());
        p.extend(issue.max_bytes.to_be_bytes());
        p.extend(issue.catalog_revision.to_be_bytes());
        p.extend(issue.membership);
        p.extend(issue.manifest);
        p.push(issue.target.provider as u8);
        p.extend(issue.target.scope_sha256);
        let root = issue
            .target
            .object_key
            .strip_suffix(&fragment.relative_path)
            .ok_or(CodecError::Inconsistent)?;
        framed(&mut p, root.as_bytes())?;
        let identity = digest(&p);
        let charged = self
            .charged
            .checked_add(issue.target.size_bytes as u64)
            .ok_or(CodecError::Bounds)?;
        let shard = shard(&fragment)?;
        let begin = fragment.first_offset;
        let end = fragment.last_offset_exclusive;
        let collision = self
            .intervals
            .range((shard, 0)..(shard, end))
            .next_back()
            .is_some_and(|(_, prior)| *prior > begin);
        if self.original.is_some_and(|selected| selected != identity)
            || charged > issue.max_bytes
            || collision
            || self.contents.len() >= Self::LIMIT
            || !self.contents.insert(issue.target.content_sha256)
        {
            return Err(CodecError::Inconsistent);
        }
        self.original = Some(identity);
        self.charged = charged;
        self.intervals.insert((shard, begin), end);
        Ok(())
    }
}

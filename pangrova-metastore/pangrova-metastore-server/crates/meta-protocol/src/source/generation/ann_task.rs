// SPDX-License-Identifier: Apache-2.0
//! Independent physical ANN reader. A witness names a real indexed source
//! in one original Native completion and does not issue any grant itself.
use meta_capability::original_v2::pangrova::protocol::v2::TaskReport;
use meta_common::digest::sha256;
use prost::Message;
use std::collections::BTreeSet;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Task {
    pub index: [u8; 16],
    pub generation: u32,
    pub plan: [u8; 32],
    pub split: [u8; 32],
    pub source: [u8; 32],
    pub outputs: [u8; 32],
    pub manifest: [u8; 32],
    pub query: [u8; 32],
    pub hold: [u8; 32],
    pub rank: u16,
    pub text:Option<super::text_task::Corpus>,
}
impl Task {
    pub fn valid(&self) -> bool {
        self.index != [0; 16]
            && self.generation <= i32::MAX as u32
            && self.rank < 4096 && self.text.as_ref().is_none_or(|c|c.valid(self.rank))
            && ![
                self.plan,
                self.split,
                self.source,
                self.outputs,
                self.manifest,
                self.query,
                self.hold,
            ]
            .contains(&[0; 32])
    }
    /// The complete physical object set for the assigned source. Exact
    /// revisions, versioned keys, bytes, checksums, roles, and the Native row
    /// locators are covered by the same digest the Worker computes itself.
    pub fn matches_original(&self, raw: &[u8], table: &str, snapshot: u64) -> bool {
        let Ok(r) = TaskReport::decode(raw) else {
            return false;
        };
        if self.text.is_some() || !self.valid()
            || r.state != 4
            || r.report_origin != 1
            || r.execution_drain_state != 1
            || r.error.is_some()
            || r.encode_to_vec() != raw
        {
            return false;
        }
        let Some(w) = r.artifact_work else {
            return false;
        };
        if w.error.is_some()
            || w.source_id != table
            || w.source_snapshot != snapshot.to_string()
            || w.staging_generation != self.generation.to_string()
        {
            return false;
        }
        let mut rows: Vec<_> = w
            .outputs
            .into_iter()
            .filter(|o| sha256(o.source_object_id.as_bytes()) == self.source)
            .collect();
        if !(2..=32).contains(&rows.len()) {
            return false;
        }
        rows.sort_unstable_by_key(|o| o.ordinal);
        let mut ids = BTreeSet::new();
        let mut roles = BTreeSet::new();
        let mut uris = BTreeSet::new();
        let mut buf = b"PANGROVA-ANN-SOURCE-OUTPUTS-V1\0".to_vec();
        buf.extend((rows.len() as u32).to_be_bytes());
        let mut prev = None;
        for o in &rows {
            if o.scope != 1
                || o.source_object_id.is_empty()
                || o.object_id.is_empty()
                || o.object_role.is_empty()
                || o.opaque_uri.is_empty()
                || o.size_bytes == 0
                || o.exact_revision.is_none()
                || o.checksum
                    .as_ref()
                    .is_none_or(|c| c.algorithm != 1 || c.digest.len() != 32)
                || !ids.insert(&o.object_id)
                || !roles.insert(o.object_role.as_str())
                || !uris.insert(&o.opaque_uri)
                || prev.is_some_and(|v| v >= o.ordinal)
            {
                return false;
            }
            prev = Some(o.ordinal);
            let b = o.encode_to_vec();
            buf.extend((b.len() as u32).to_be_bytes());
            buf.extend(b);
        }
        roles.contains("ROW_LOCATORS") && sha256(&buf) == self.outputs
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use meta_capability::original_v2::pangrova::protocol::v2::{
        ArtifactObject, ArtifactWorkReport, Checksum, ExactObjectRevisionRef,
    };
    fn object(role: &str, id: &str, n: u32) -> ArtifactObject {
        ArtifactObject {
            object_id: id.into(),
            opaque_uri: format!("s3://original/{id}"),
            size_bytes: 5,
            checksum: Some(Checksum {
                algorithm: 1,
                digest: vec![9; 32],
            }),
            object_role: role.into(),
            source_object_id: "sid".into(),
            row_count: 1,
            ordinal: n,
            scope: 1,
            s3_version_id: "ver".into(),
            exact_revision: Some(ExactObjectRevisionRef {
                provider: 1,
                scope_sha256: vec![6; 32],
                object_key: id.into(),
                version_id: "ver".into(),
                size_bytes: Some(5),
            }),
            ..Default::default()
        }
    }
    #[test]
    fn requires_complete_original_rank_members_and_exact_versions() {
        let objects = vec![
            object("GRAPH", "graph", 0),
            object("ROW_LOCATORS", "rows", 1),
        ];
        let mut bytes = b"PANGROVA-ANN-SOURCE-OUTPUTS-V1\0".to_vec();
        bytes.extend(2u32.to_be_bytes());
        for o in &objects {
            let encoded = o.encode_to_vec();
            bytes.extend((encoded.len() as u32).to_be_bytes());
            bytes.extend(encoded)
        }
        let w = ArtifactWorkReport {
            source_id: "cat.db.t".into(),
            source_snapshot: "27".into(),
            staging_generation: "3".into(),
            outputs: objects,
            ..Default::default()
        };
        let report = TaskReport {
            state: 4,
            report_origin: 1,
            execution_drain_state: 1,
            artifact_work: Some(w),
            ..Default::default()
        };
        let a = Task {
            text:None,
            index: [1; 16],
            generation: 3,
            plan: [2; 32],
            split: [3; 32],
            source: sha256(b"sid"),
            outputs: sha256(&bytes),
            manifest: [4; 32],
            query: [6; 32],
            hold: [5; 32],
            rank: 0,
        };
        assert!(a.matches_original(&report.encode_to_vec(), "cat.db.t", 27));
        assert!(!a.matches_original(&report.encode_to_vec(), "cat.db.other", 27));
        assert!(!a.matches_original(&report.encode_to_vec(), "cat.db.t", 28));
        for mode in 0..4 {
            let mut altered = report.clone();
            let objects = &mut altered.artifact_work.as_mut().unwrap().outputs;
            match mode {
                0 => {
                    objects.pop();
                }
                1 => objects[1].exact_revision.as_mut().unwrap().version_id = "other".into(),
                2 => objects[0].source_object_id = "another".into(),
                _ => objects[1].object_role = "GRAPH".into(),
            }
            assert!(!a.matches_original(&altered.encode_to_vec(), "cat.db.t", 27));
        }
    }
}

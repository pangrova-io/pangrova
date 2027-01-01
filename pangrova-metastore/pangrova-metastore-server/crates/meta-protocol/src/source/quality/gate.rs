// SPDX-License-Identifier: Apache-2.0
//! A pre-commit check is a signed internal operation, never a caller-visible listing.
use super::{framed, positive, QualityScope};
use crate::{
    index::Hash,
    source::{publication::DdlExecutionOwner, session::require_hash},
    storage::CodecError,
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteQualityQuery {
    pub scope: QualityScope,
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub commit_fingerprint: Hash,
    pub expected_head_revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteQualityProof {
    pub event_sha256: Hash,
    pub applied_revision: u64,
    pub content_sha256: Hash,
    pub source_sha256: Hash,
}

impl WriteQualityQuery {
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        self.scope.validate()?;
        require_hash(&self.acceptance_sha256)?;
        require_hash(&self.commit_fingerprint)?;
        positive(self.expected_head_revision)?;
        let mut bytes = b"PANGROVA-META-WRITE-QUALITY-GATE-V17\0".to_vec();
        self.owner.append(&mut bytes)?;
        bytes.extend(self.acceptance_sha256);
        framed(&mut bytes, self.scope.principal.as_bytes())?;
        bytes.extend(self.scope.authorization_revision.to_be_bytes());
        self.scope.target.append(&mut bytes)?;
        bytes.extend(self.scope.catalog_revision.to_be_bytes());
        bytes.extend(self.expected_head_revision.to_be_bytes());
        bytes.extend(self.commit_fingerprint);
        Ok(Sha256::digest(bytes).into())
    }
}

#[test]
fn quality_write_gate_matches_the_java_attestation_commitment() {
    let query = WriteQualityQuery {
        scope: QualityScope {
            target: super::QualityTarget {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "inc-lake".into(),
                schema: "sales".into(),
                table: "orders".into(),
                table_uuid: 0x0123456789abcdef0123456789abcdefu128.to_be_bytes(),
            },
            principal: "alice".into(),
            authorization_revision: 7,
            catalog_revision: 11,
        },
        owner: DdlExecutionOwner {
            execution_id: "quality".into(),
            owner_id: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 3,
            coordinator_certificate_sha256: [25; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [33; 32],
        commit_fingerprint: [34; 32],
        expected_head_revision: 3,
    };
    assert_eq!(
        crate::source::publication::hex(&query.statement_sha256().unwrap()),
        "171ad321057cd24ab5af71d80170018d1eca5f0f74ff7e84d6520a79ad58ae5e"
    );
}

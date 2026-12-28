// SPDX-License-Identifier: Apache-2.0
//! The authenticated issuer reserves one ordered vector. Authority decides severity
//! from its own rules, never from a supplied verdict.
use super::*;
use crate::source::quality::{QualityScope, WriteQualityQuery};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteQualityMeasurement {
    pub total_rows: u64,
    pub failed_rows: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteQualityEvidence {
    pub catalog_revision: u64,
    pub expected_head_revision: u64,
    pub commit_fingerprint: Hash,
    pub issuer_certificate_sha256: Hash,
    pub issuer_enrollment_revision: u64,
    pub measurements: Vec<WriteQualityMeasurement>,
}

impl WriteQualityEvidence {
    pub fn selection(&self, request: &QualityResultRequest) -> WriteQualityQuery {
        WriteQualityQuery {
            scope: QualityScope {
                target: request.target.clone(),
                principal: request.principal.clone(),
                authorization_revision: request.authorization_revision,
                catalog_revision: self.catalog_revision,
            },
            owner: request.owner.clone(),
            acceptance_sha256: request.acceptance_sha256,
            expected_head_revision: self.expected_head_revision,
            commit_fingerprint: self.commit_fingerprint,
        }
    }

    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        request: &QualityResultRequest,
    ) -> Result<(), CodecError> {
        self.selection(request).statement_sha256()?;
        require_hash(&self.issuer_certificate_sha256)?;
        positive(self.issuer_enrollment_revision)?;
        if self.issuer_certificate_sha256 == request.owner.coordinator_certificate_sha256
            || self.measurements.len() != request.rule_ids.len()
            || request.scheduled_issuer.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.expected_head_revision.to_be_bytes());
        p.extend(self.commit_fingerprint);
        p.extend(self.issuer_certificate_sha256);
        p.extend(self.issuer_enrollment_revision.to_be_bytes());
        for row in &self.measurements {
            if row.total_rows > i64::MAX as u64 || row.failed_rows > row.total_rows {
                return Err(CodecError::Inconsistent);
            }
            p.extend(row.total_rows.to_be_bytes());
            p.extend(row.failed_rows.to_be_bytes());
        }
        Ok(())
    }

    pub(super) fn read(r: &mut Cursor<'_>, count: usize) -> Result<Self, CodecError> {
        Ok(Self {
            catalog_revision: r.u64()?,
            expected_head_revision: r.u64()?,
            commit_fingerprint: hash(r)?,
            issuer_certificate_sha256: hash(r)?,
            issuer_enrollment_revision: r.u64()?,
            measurements: (0..count)
                .map(|_| {
                    Ok(WriteQualityMeasurement {
                        total_rows: r.u64()?,
                        failed_rows: r.u64()?,
                    })
                })
                .collect::<Result<_, CodecError>>()?,
        })
    }
}

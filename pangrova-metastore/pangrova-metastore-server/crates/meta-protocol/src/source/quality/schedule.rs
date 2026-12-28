// SPDX-License-Identifier: Apache-2.0
//! Internal maintenance discovery only. A schedule page is never SQL admission.
use super::{positive, CodecError, QualityRule, QualityTarget};
use crate::{
    command::InstantValue,
    coordinator::{append_fence, CoordinatorFence},
};

/// Each row can select a different ACL and managed table. Never round a larger
/// caller request down to a partial response.
pub const MAX_SCHEDULE_PAGE: u32 = 16;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityScheduleQuery {
    pub holder: CoordinatorFence,
    pub epoch: i64,
    pub after: u64,
    /// None selects only the current high watermark, without enumerating rows.
    pub through: Option<u64>,
    pub limit: u32,
}

impl QualityScheduleQuery {
    pub fn validate(&self) -> Result<(), CodecError> {
        append_fence(&self.holder, &mut Vec::new())?;
        if self.epoch <= 0 {
            return Err(CodecError::Bounds);
        }
        match self.through {
            None if self.after == 0 && self.limit == 0 => Ok(()),
            Some(end) if self.after < end && (1..=MAX_SCHEDULE_PAGE).contains(&self.limit) => {
                positive(end)
            }
            _ => Err(CodecError::Bounds),
        }
    }
}

/// Names resolve from the current UUID binding, including after a rename.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityScheduledRule {
    pub target: QualityTarget,
    pub catalog_revision: u64,
    pub rule: QualityRule,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityScheduleRead {
    pub horizon: u64,
    pub last_visited: u64,
    /// Only for the proven maintenance holder. Missing authorization is not deletion.
    pub observed_ids: Vec<u64>,
    pub rows: Vec<QualityScheduledRule>,
    pub authorization_revision: u64,
    pub valid_through: InstantValue,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::CoordinatorIdentity;

    #[test]
    fn schedule_scan_distinguishes_watermark_from_a_bounded_interval() {
        let mut q = QualityScheduleQuery {
            holder: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: "one".into(),
                    incarnation: "registration".into(),
                },
                generation: 1,
                token: 2,
            },
            epoch: 3,
            after: 0,
            through: None,
            limit: 0,
        };
        q.validate().unwrap();
        q.after = 1;
        assert!(q.validate().is_err());
        q.through = Some(3);
        assert!(q.validate().is_err());
        q.limit = MAX_SCHEDULE_PAGE;
        q.validate().unwrap();
        for (after, through, limit) in [
            (0, None, 1),
            (0, Some(1), MAX_SCHEDULE_PAGE + 1),
            (1, Some(1), 1),
            (2, Some(1), 1),
            (0, Some(i64::MAX as u64 + 1), 1),
        ] {
            assert!(QualityScheduleQuery {
                after,
                through,
                limit,
                ..q.clone()
            }
            .validate()
            .is_err());
        }
        q.epoch = 0;
        assert!(q.validate().is_err());
        q.epoch = 4;
        q.holder.token = 0;
        assert!(q.validate().is_err());
    }
}

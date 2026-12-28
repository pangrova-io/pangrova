// SPDX-License-Identifier: Apache-2.0
//! A name cursor cannot cross an authorization, deployment or ruleset change.
use super::{field, positive, rule_name, CodecError, QualityRule, QualityTarget};
use crate::command::InstantValue;

pub const MAX_RULE_PAGE: u32 = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityScope {
    pub target: QualityTarget,
    pub principal: String,
    pub authorization_revision: u64,
    pub catalog_revision: u64,
}

impl QualityScope {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.target.append(&mut Vec::new())?;
        field(&self.principal, 512)?;
        positive(self.authorization_revision)?;
        positive(self.catalog_revision)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityPageQuery {
    /// Exact lookup never scans or resumes a listing, even when the name is absent.
    pub exact_name: Option<String>,
    pub after_name: Option<String>,
    pub expected_rule_revision: Option<u64>,
    pub limit: u32,
}

impl QualityPageQuery {
    pub fn validate(&self) -> Result<(), CodecError> {
        if !(1..=MAX_RULE_PAGE).contains(&self.limit) {
            return Err(CodecError::Bounds);
        }
        if let Some(name) = &self.exact_name {
            if self.limit != 1 || self.after_name.is_some() || self.expected_rule_revision.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            return rule_name(name);
        }
        match (&self.after_name, self.expected_rule_revision) {
            (Some(name), Some(revision)) => {
                rule_name(name)?;
                positive(revision)
            }
            (None, None) => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityRead {
    pub rule_revision: u64,
    pub rows: Vec<QualityRule>,
    pub next_name: Option<String>,
    pub valid_through: InstantValue,
}

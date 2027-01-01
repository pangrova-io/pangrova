//! A single authenticated metadata observation, without a second SQL or storage namespace.
use super::{identifier, positive, CodecError, InstantValue, SemanticPublication, SemanticVersion};

pub const MAX_SEMANTIC_STATUSES: u32 = 10_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SemanticPurpose {
    Create,
    Publish,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticQuery {
    Version {
        view: String,
        version: u64,
        purpose: SemanticPurpose,
    },
    Publication {
        view: String,
    },
    Statuses {
        limit: u32,
    },
}

impl SemanticQuery {
    pub fn validate(&self, tenant: &str, catalog: &str, schema: &str) -> Result<(), CodecError> {
        for field in [tenant, catalog, schema] {
            identifier(field)?;
        }
        match self {
            Self::Version { view, version, .. } => {
                identifier(view)?;
                positive(*version)
            }
            Self::Publication { view } => identifier(view),
            Self::Statuses { limit } if (1..=MAX_SEMANTIC_STATUSES).contains(limit) => Ok(()),
            Self::Statuses { .. } => Err(CodecError::Bounds),
        }
    }
}

/// SHOW deliberately excludes the definition, validation diagnostics and dependency names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticStatus {
    pub view: String,
    pub version: u64,
    pub owner_principal: String,
    pub validated: bool,
    pub created_at: InstantValue,
    pub active_version: Option<u64>,
    pub publication_epoch: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticResult {
    Version(Option<Box<SemanticVersion>>),
    Publication(Option<SemanticPublication>),
    Statuses(Vec<SemanticStatus>),
    TooMany,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticRead {
    pub authorization_revision: u64,
    pub valid_through: InstantValue,
    pub result: SemanticResult,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticScope {
    pub tenant: String,
    pub principal: String,
    pub catalog: String,
    pub schema: String,
    pub authorization_revision: u64,
}

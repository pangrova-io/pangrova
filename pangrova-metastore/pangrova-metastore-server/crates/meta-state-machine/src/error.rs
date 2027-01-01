//! Typed errors at the deterministic apply boundary.
//!
//! Every already-committed command either produces a deterministic
//! [`meta_protocol::command::TypedResponse`] (including deterministic business
//! rejections) or fails with one of these typed errors. Only corrupt selected
//! state or an internal adapter invariant violation may fail apply, and only
//! those failures quarantine the physical group.
use std::fmt;
use std::io;

#[derive(Debug)]
pub enum ApplyError {
    /// Selected durable state could not be decoded or violated an invariant.
    Corrupt(io::Error),
    /// Internal state-machine/adapter contract violation.
    Internal(io::Error),
}

impl ApplyError {
    pub fn corrupt(message: &'static str) -> Self {
        Self::Corrupt(io::Error::new(io::ErrorKind::InvalidData, message))
    }
    pub fn internal(message: &'static str) -> Self {
        Self::Internal(io::Error::other(message))
    }
    /// Both variants are fatal for the physical owner; deterministic business
    /// rejections are returned as `Ok(TypedResponse)` and never reach here.
    pub fn quarantines(&self) -> bool {
        matches!(self, Self::Corrupt(_) | Self::Internal(_))
    }
    pub fn into_io(self) -> io::Error {
        match self {
            Self::Corrupt(e) | Self::Internal(e) => e,
        }
    }
}
impl From<io::Error> for ApplyError {
    fn from(error: io::Error) -> Self {
        Self::Corrupt(error)
    }
}
impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt(e) => write!(f, "corrupt selected state: {e}"),
            Self::Internal(e) => write!(f, "internal apply invariant: {e}"),
        }
    }
}
impl std::error::Error for ApplyError {}

//! Protocol-specific values and checked decoding shared by the durable
//! model and request validators. This module has no host or storage I/O.
mod cursor;
mod time;

pub(crate) use cursor::Cursor;
use std::fmt;
pub use time::InstantValue;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CodecError {
    Truncated,
    Bounds,
    Kind,
    Schema,
    Feature,
    Checksum,
    Inconsistent,
    NonCanonical,
    Utf8,
}
impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid persisted Meta value: {self:?}")
    }
}
impl std::error::Error for CodecError {}

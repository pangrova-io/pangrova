//! Shared preconditions on the selected state-machine view.
//! This module has no administrator or command-specific policy.
use meta_storage::{Family, ReadView};
use std::io;
pub(crate) fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(crate) fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("required root authority state missing"))
}
pub(crate) fn prior(rev: u64, previous: u64) -> io::Result<()> {
    if rev > previous {
        return Err(err(
            "root authority record exceeds selected applied boundary",
        ));
    }
    Ok(())
}

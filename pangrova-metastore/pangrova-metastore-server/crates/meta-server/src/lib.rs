//! One product host assembly. All physical groups use the real recovered
//! owner; network role authority is supplied by the committed directory.
pub mod authority;
pub mod bootstrap;
pub mod cli;
pub mod clock;
pub mod config;
pub mod observability;
pub mod operator;
pub mod runtime;

#[cfg(test)]
#[path = "../../testing/pki.rs"]
mod pki;

#[cfg(test)]
#[path = "../../testing/backup_observation.rs"]
mod backup_observation;

#[cfg(test)]
mod qualification;

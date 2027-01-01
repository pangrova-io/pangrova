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

#[doc(hidden)]
pub mod qualification_support;

#[cfg(test)]
#[path = "../../testing/pki.rs"]
mod pki;

#[cfg(test)]
#[path = "../../testing/config_fixture.rs"]
mod config_fixture;

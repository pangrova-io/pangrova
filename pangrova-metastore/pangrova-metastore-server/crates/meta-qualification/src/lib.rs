//! Non-published MetaServer qualification scenarios and shared test fixtures.
//! The scenario tree preserves its original `qualification::` test paths so
//! the formal acceptance map and evidence scripts select the same cases.
#![cfg_attr(not(test), allow(dead_code))]

#[cfg(test)]
mod qualification;

#[cfg(test)]
#[path = "../../testing/pki.rs"]
mod pki;

#[cfg(test)]
#[path = "../../testing/backup_observation.rs"]
mod backup_observation;

#[cfg(test)]
#[path = "../../testing/config_fixture.rs"]
mod config_fixture;

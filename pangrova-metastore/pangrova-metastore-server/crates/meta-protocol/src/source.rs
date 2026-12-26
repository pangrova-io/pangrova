//! Source publication protocols grouped by their persisted domain.
pub mod acl;
pub mod bootstrap {
    pub mod command;
    pub mod import;
    pub mod receipt;
}
pub mod budget;
pub mod catalog;
pub mod file;
pub mod input;
pub mod policy;
pub mod prepare;
pub mod publication;
pub mod qualification;
pub mod session;
pub mod subject;
pub mod task;
pub mod transport;

pub mod stage;

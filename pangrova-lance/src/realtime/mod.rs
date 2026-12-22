//! Durable event-log state shared by realtime operations.

#[cfg(feature = "official-candidate")]
pub(crate) mod event_memwal;

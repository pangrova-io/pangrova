//! Shared bounded timeout parsing for the offline operator commands.
use crate::config::input::invalid;
use std::{io, time::Duration};

pub(crate) fn parse_timeout_millis(
    text: &str,
    max: u64,
    message: &'static str,
) -> io::Result<Duration> {
    if text.is_empty() || text.len() > 20 || !text.bytes().all(|value| value.is_ascii_digit()) {
        return Err(invalid(message));
    }
    let millis = text.parse::<u64>().map_err(|_| invalid(message))?;
    if millis == 0 || millis > max {
        return Err(invalid(message));
    }
    Ok(Duration::from_millis(millis))
}

/// Operator network commands share the 1..5000 ms bound.
pub(crate) fn parse_operator_timeout(text: &str) -> io::Result<Duration> {
    parse_timeout_millis(text, 5000, "operator RPC timeout must be 1..5000 ms")
}

/// Readiness probes share the wider 1..10000 ms bound.
pub(crate) fn parse_probe_timeout(text: &str) -> io::Result<Duration> {
    parse_timeout_millis(text, 10_000, "readiness probe timeout must be 1..10000 ms")
}

pub(crate) fn parse_positive_u64(text: &str, name: &'static str) -> io::Result<u64> {
    if text.is_empty() || text.len() > 20 || !text.bytes().all(|value| value.is_ascii_digit()) {
        return Err(invalid(name));
    }
    let value = text.parse::<u64>().map_err(|_| invalid(name))?;
    if value == 0 {
        return Err(invalid(name));
    }
    Ok(value)
}

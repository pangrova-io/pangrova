//! The actual pinned legacy Arrow output contract, independent of the heavy
//! Lance Dataset engine and linked with no production C ABI of its own.
#[cfg(test)]
#[path = "../../../src/reader_output.rs"]
mod reader_output;

#[cfg(test)]
#[path = "../../../src/physical_schema.rs"]
mod physical_schema;

#[cfg(test)]
#[path = "../../../src/physical_write_metrics.rs"]
mod physical_write_metrics;

//! Official Lance SDK adapter for Pangrova Native.
//!
//! The supported external entry point is `include/lance_c_ffi.h`, backed by
//! one release archive. The Rust domains below are crate-internal.
#![cfg(any(test, feature = "snapshot-reader", feature = "staged-writer"))]

#[macro_use]
mod ffi;
mod blob;
mod read;
mod realtime;
mod schema;
mod storage;
mod table;
mod write;

#[cfg(any(test, feature = "qualification"))]
mod qualification;

#[cfg(feature = "native-read-abi")]
pub use pangrova_native_filesystem::canonical;

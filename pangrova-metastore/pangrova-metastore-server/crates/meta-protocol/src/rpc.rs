//! Generated Meta v1 RPCs use one canonical codec for both services and clients.

pub mod canonical_codec;
include!(concat!(env!("OUT_DIR"), "/pangrova.protocol.meta.v1.rs"));

#[cfg(test)]
mod tests;

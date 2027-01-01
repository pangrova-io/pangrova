//! Generated Meta v1 RPCs use one bounded standard-protobuf codec for both
//! services and clients. Canonical bytes remain an application-layer contract.

mod intent;
pub mod protobuf;
include!(concat!(env!("OUT_DIR"), "/pangrova.protocol.meta.v1.rs"));

#[cfg(test)]
mod tests;

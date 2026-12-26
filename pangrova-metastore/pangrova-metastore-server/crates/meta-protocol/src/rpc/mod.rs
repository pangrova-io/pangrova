pub mod canonical_codec;
include!(concat!(env!("OUT_DIR"), "/pangrova.protocol.meta.v1.rs"));

#[cfg(test)]
mod order;

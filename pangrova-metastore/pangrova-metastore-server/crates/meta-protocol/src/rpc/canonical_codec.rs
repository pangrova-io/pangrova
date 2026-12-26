//! The single strict Protobuf wire decoder, before generated object admission.
//! gRPC transport must also enforce matching full message-size limit.
#[cfg(test)]
use prost::bytes::BufMut;
use prost::{bytes::Buf, Message};
use std::marker::PhantomData;
use tonic::{
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    Status,
};
pub const MAX_WIRE_BYTES: usize = 8 * 1024 * 1024;
pub struct CanonicalCodec<E, D>(PhantomData<(E, D)>);
impl<E, D> Default for CanonicalCodec<E, D> {
    fn default() -> Self {
        Self(PhantomData)
    }
}
pub struct CanonicalEncoder<E>(PhantomData<E>);
pub struct CanonicalDecoder<D>(PhantomData<D>);
impl<E, D> Codec for CanonicalCodec<E, D>
where
    E: Message + Send + 'static,
    D: Message + Default + Send + 'static,
{
    type Encode = E;
    type Decode = D;
    type Encoder = CanonicalEncoder<E>;
    type Decoder = CanonicalDecoder<D>;
    fn encoder(&mut self) -> Self::Encoder {
        CanonicalEncoder(PhantomData)
    }
    fn decoder(&mut self) -> Self::Decoder {
        CanonicalDecoder(PhantomData)
    }
}
impl<E: Message> Encoder for CanonicalEncoder<E> {
    type Item = E;
    type Error = Status;
    fn encode(&mut self, item: E, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        if item.encoded_len() > MAX_WIRE_BYTES {
            return Err(Status::resource_exhausted("Meta wire bound"));
        }
        item.encode(dst)
            .map_err(|_| Status::internal("Meta canonical encoding"))
    }
}
impl<D: Message + Default> Decoder for CanonicalDecoder<D> {
    type Item = D;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<D>, Status> {
        if src.remaining() > MAX_WIRE_BYTES {
            return Err(Status::resource_exhausted("Meta wire bound"));
        }
        let wire = src.copy_to_bytes(src.remaining());
        let message =
            D::decode(wire.clone()).map_err(|_| Status::invalid_argument("malformed Meta wire"))?;
        // Prost discards unknown fields and merges duplicate singular/oneof fields;
        // compare before handing the decoded object to any handler.
        if message.encode_to_vec().as_slice() != wire.as_ref() {
            return Err(Status::invalid_argument("noncanonical Meta wire"));
        }
        Ok(Some(message))
    }
}
/// Test and adversarial client only: raw bytes are sent without normalization.
#[cfg(test)]
pub struct RawClientCodec<D>(PhantomData<D>);
#[cfg(test)]
impl<D> Default for RawClientCodec<D> {
    fn default() -> Self {
        Self(PhantomData)
    }
}
#[cfg(test)]
pub struct RawEncoder;
#[cfg(test)]
impl Encoder for RawEncoder {
    type Item = Vec<u8>;
    type Error = Status;
    fn encode(&mut self, item: Vec<u8>, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put_slice(&item);
        Ok(())
    }
}
#[cfg(test)]
impl<D: Message + Default + Send + 'static> Codec for RawClientCodec<D> {
    type Encode = Vec<u8>;
    type Decode = D;
    type Encoder = RawEncoder;
    type Decoder = CanonicalDecoder<D>;
    fn encoder(&mut self) -> RawEncoder {
        RawEncoder
    }
    fn decoder(&mut self) -> Self::Decoder {
        CanonicalDecoder(PhantomData)
    }
}

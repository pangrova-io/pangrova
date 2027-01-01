//! Bounded Protobuf transport codec for generated Meta v1 RPCs.
//!
//! The transport accepts standard protobuf encodings: arbitrary field order,
//! unknown fields, and interleaved `oneof` layouts from Java or Prost all decode
//! to the same generated message. This codec enforces only the shared wire-size
//! bound and rejects malformed frames; canonical byte equality is no longer
//! enforced at the transport. Canonical bytes for signed or persisted intents
//! remain enforced at the application boundaries where those contracts apply.
//! gRPC transport must also enforce a matching full message-size limit.
#[cfg(test)]
use prost::bytes::BufMut;
use prost::{bytes::Buf, Message};
use std::marker::PhantomData;
use tonic::{
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    Status,
};
/// Full-message wire bound shared by Meta v1 transport and callers' frame limits.
pub const MAX_WIRE_BYTES: usize = 8 * 1024 * 1024;
/// Bounded standard-protobuf codec for one generated unary or streaming message pair.
pub struct BoundedProtobufCodec<E, D>(PhantomData<(E, D)>);
impl<E, D> Default for BoundedProtobufCodec<E, D> {
    fn default() -> Self {
        Self(PhantomData)
    }
}
/// Encodes generated messages after enforcing [`MAX_WIRE_BYTES`].
pub struct ProtobufEncoder<E>(PhantomData<E>);
/// Decodes any valid protobuf encoding after enforcing [`MAX_WIRE_BYTES`].
pub struct ProtobufDecoder<D>(PhantomData<D>);
impl<E, D> Codec for BoundedProtobufCodec<E, D>
where
    E: Message + Send + 'static,
    D: Message + Default + Send + 'static,
{
    type Encode = E;
    type Decode = D;
    type Encoder = ProtobufEncoder<E>;
    type Decoder = ProtobufDecoder<D>;
    fn encoder(&mut self) -> Self::Encoder {
        ProtobufEncoder(PhantomData)
    }
    fn decoder(&mut self) -> Self::Decoder {
        ProtobufDecoder(PhantomData)
    }
}

fn check_wire_bound(len: usize) -> Result<(), Status> {
    if len > MAX_WIRE_BYTES {
        return Err(Status::resource_exhausted("Meta wire bound"));
    }
    Ok(())
}

pub(super) fn encode_frame<E: Message>(
    item: &E,
    dst: &mut impl prost::bytes::BufMut,
) -> Result<(), Status> {
    check_wire_bound(item.encoded_len())?;
    item.encode(dst)
        .map_err(|_| Status::internal("Meta canonical encoding"))
}

pub(super) fn decode_frame<D: Message + Default>(wire: &[u8]) -> Result<D, Status> {
    check_wire_bound(wire.len())?;
    D::decode(wire).map_err(|_| Status::invalid_argument("malformed Meta wire"))
}

impl<E: Message> Encoder for ProtobufEncoder<E> {
    type Item = E;
    type Error = Status;
    fn encode(&mut self, item: E, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        encode_frame(&item, dst)
    }
}
impl<D: Message + Default> Decoder for ProtobufDecoder<D> {
    type Item = D;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<D>, Status> {
        check_wire_bound(src.remaining())?;
        let wire = src.copy_to_bytes(src.remaining());
        decode_frame(&wire).map(Some)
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
    type Decoder = ProtobufDecoder<D>;
    fn encoder(&mut self) -> RawEncoder {
        RawEncoder
    }
    fn decoder(&mut self) -> Self::Decoder {
        ProtobufDecoder(PhantomData)
    }
}
